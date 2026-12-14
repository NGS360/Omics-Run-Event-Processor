
import json
import os
import re
import requests
from datetime import datetime, timezone

import boto3
from logger import get_logger
from utils import get_auth_token

logger = get_logger()
omics_client = boto3.client('omics')
s3_client = boto3.client('s3')

API_SERVER = os.environ['API_SERVER']

INLINE_PARAMETERS_MAX_BYTES = 256000
INLINE_PARAMETERS_THRESHOLD_BYTES = INLINE_PARAMETERS_MAX_BYTES * 0.9
PARAMETERS_FILE_MAX_BYTES = 104857600


def _parameters_s3_key(project_id, wes_run_id) -> str:
    """
    Build the S3 key for an offloaded run parameters file, following the
    existing omics bucket layout:

        Project/<project id>/run-parameters/<wes run id>.json
    """
    # Both values reach us from the caller's tags, so keep them key-safe.
    safe_project_id = re.sub(r'[^A-Za-z0-9._-]', '_', str(project_id))[:128]
    safe_wes_run_id = re.sub(r'[^A-Za-z0-9._-]', '_', str(wes_run_id))[:128]
    return f"Project/{safe_project_id}/run-parameters/{safe_wes_run_id}.json"


def _offload_parameters_to_s3(parameters_bytes, project_id, wes_run_id) -> str:
    """
    Write run parameters to S3 and return the s3:// URI to hand to StartRun.
    """
    bucket = os.environ.get('DATA_LAKE_BUCKET')

    key = _parameters_s3_key(project_id, wes_run_id)
    put_kwargs = {
        'Bucket': bucket,
        'Key': key,
        'Body': parameters_bytes,
        'ContentType': 'application/json',
        'ServerSideEncryption': 'AES256',
    }
    s3_client.put_object(**put_kwargs)
    return f"s3://{bucket}/{key}"


def submit_omics_run(event) -> dict:
    """
    Handle workflow submission requests from GA4GH WES API.
    Submits new workflows to AWS Omics.
    """
    logger.info(f"Received workflow submission request: "
                f"{json.dumps(event, default=str)[:500]}...")
    try:
        # Validate input parameters
        is_valid, error_msg = _validate_submission_request(event)
        if not is_valid:
            return {
                'statusCode': 400,
                'error': 'ValidationError',
                'message': error_msg
            }

        # Extract parameters
        wes_run_id = event['wes_run_id']
        workflow_url = event['workflow_id']
        workflow_engine_params = event.get('workflow_engine_parameters', {})

        # Process workflow_url
        if workflow_url.isdigit():
            workflow_id = workflow_url
        else:
            # An id with no '/' at all used to raise IndexError here, which the
            # except below reported as a 500 OmicsSubmissionError. It is a
            # malformed request, so answer it the same way as a non-numeric id.
            workflow_url_parts = workflow_url.split('/')
            workflow_id = (workflow_url_parts[1]
                           if len(workflow_url_parts) > 1 else '')
            if not workflow_id.isdigit():
                msg = (f"Unexpected Workflow ID format {workflow_url}. Example: "
                       f"arn:aws:omics:<region>:<account_id>:workflow/<workflow_id>/version/<version_name>")
                return {
                    'statusCode': 400,
                    'error': 'ValidationError',
                    'message': msg
                }
            if len(workflow_url_parts) == 4:
                workflow_version = workflow_url_parts[3]
                workflow_engine_params["workflowVersionName"] = workflow_version

        # Set output URI - use provided or default
        output_uri = workflow_engine_params.get('outputUri')

        # Set task name
        if "name" in workflow_engine_params:
            task_name = workflow_engine_params['name']
        elif "tags" in event and "TaskName" in event['tags']:
            task_name = event['tags']['TaskName']
        else:
            task_name = f"wes-run-{wes_run_id}"

        # Build basic Omics parameters
        kwargs = {
            'workflowId': workflow_id,
            'roleArn': os.environ['OMICS_ROLE_ARN'],
            'outputUri': output_uri,
            'name': task_name,
            'tags': {'WESRunId': wes_run_id, **event.get('tags', {})},
            'retentionMode': 'REMOVE',
        }

        # Pass run parameters inline when they fit, otherwise stage them in S3
        # and pass the location instead. StartRun accepts 'parameters' or
        # 'parametersUri', never both.
        parameters = event.get('parameters', {})
        parameters_bytes = json.dumps(parameters, separators=(',', ':')).encode('utf-8')
        parameters_size = len(parameters_bytes)
        parameters_uri = None

        if parameters_size <= INLINE_PARAMETERS_THRESHOLD_BYTES:
            kwargs['parameters'] = parameters
        elif parameters_size > PARAMETERS_FILE_MAX_BYTES:
            msg = (f"Run parameters are {parameters_size} bytes, which exceeds "
                   f"the HealthOmics maximum of {PARAMETERS_FILE_MAX_BYTES} "
                   f"bytes for a parameters file in S3")
            logger.error(msg)
            return {
                'statusCode': 400,
                'error': 'ValidationError',
                'message': msg,
            }
        else:
            parameters_uri = _offload_parameters_to_s3(
                parameters_bytes, event['tags']['ProjectId'], wes_run_id
            )
            kwargs['parametersUri'] = parameters_uri
            logger.info(
                f"Run parameters are {parameters_size} bytes, over the inline "
                f"threshold of {INLINE_PARAMETERS_THRESHOLD_BYTES}. Staged "
                f"them at {parameters_uri} and passing parametersUri."
            )

        # Add optional parameters if provided
        engine_params = ['workflowVersionName', 'cacheId', 'storageType', 'storageCapacity', "networkingMode", "configurationName"]
        for setting in engine_params:
            if setting in workflow_engine_params:
                kwargs[setting] = workflow_engine_params[setting]

        # Submit to Omics
        response = omics_client.start_run(**kwargs)
        omics_run_id = response['id']

        logger.info(f"Started Omics run {omics_run_id} "
                    f"for WES run {wes_run_id}")

        response_body = {
            'statusCode': 200,
            'omics_run_id': omics_run_id,
            'output_uri': output_uri,
            'message': 'Workflow submitted successfully',
            'wes_run_id': wes_run_id
        }
        if parameters_uri:
            response_body['parameters_uri'] = parameters_uri
        return response_body

    except Exception as e:
        logger.error(f"Error submitting workflow: {str(e)}")
        return {
            'statusCode': 500,
            'error': 'OmicsSubmissionError',
            'message': str(e)
        }


def _validate_submission_request(event) -> tuple[bool, str]:
    """
    Validate workflow submission request.

    Args:
        event: Lambda event containing submission request

    Returns:
        tuple: (is_valid, error_message)
    """
    required_fields = [
        'action', 'wes_run_id', 'workflow_id', 'workflow_engine_parameters'
    ]

    # Make sure the event contains all required fields
    for field in required_fields:
        if field not in event:
            return False, f"Missing required field: {field}"
    if 'outputUri' not in event.get('workflow_engine_parameters'):
        return False, "Missing required field: outputUri"

    # The only supported action is 'submit_workflow' for now
    if event['action'] != 'submit_workflow':
        return False, f"Invalid action: {event['action']}"

    # Validate workflow_id - it should be a non-empty string
    workflow_id = event.get('workflow_id', '')
    if not workflow_id or len(workflow_id) < 1:
        return False, f"Invalid workflow_id: {workflow_id}. " \
                      "Workflow ID is required"

    return True, None


def _pingback_to_ga4ghwes(lambda_response, event):
    # Call GA4GH WES API Server
    if "tags" in event and "callback_url" in event["tags"] and "WESRunId" in event["tags"]:
        api_url = event["tags"]["callback_url"]
    else:
        logger.info(
            "No callback url or GA4GH WES run_id provided. Skip pingback to GA4GH."
        )
        return

    headers = {'Content-Type': 'application/json'}
    headers['X-Internal-API-Key'] = get_auth_token()

    data = {
        "wes_run_id": event["tags"]["WESRunId"],
        "event_time": datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
    }

    if lambda_response["statusCode"] == 200:
        data["status"] = "PENDING"
        data["omics_run_id"] = lambda_response["omics_run_id"]
    else:
        data["status"] = "FAILED"
        data["failure_reason"] = lambda_response["message"]

    try:
        response = requests.post(
            api_url, headers=headers, data=json.dumps(data), timeout=10
        )
        response.raise_for_status()
        logger.info(
            "Successfully sent event to API server: %s", response.status_code
        )
    except requests.exceptions.RequestException as e:
        logger.error("Error sending event to API server: %s", str(e))


def cancel_omics_run(event) -> dict:
    """
    Cancel an in-flight AWS Omics run.

    Invoked by the GA4GH WES service when a user cancels a run. The WES DB
    row is already moved to CANCELING by the caller; this actually stops the
    run on the Omics side. The resulting Omics "Run Status Change" event
    (CANCELLED) comes back through EventBridge and is what finally moves the
    WES run to CANCELED, so this handler does not ping back directly.
    """
    logger.info(f"Received Omics run cancellation request: "
                f"{json.dumps(event, default=str)[:500]}...")

    wes_run_id = event.get('wes_run_id')
    omics_run_id = event.get('omics_run_id')

    if not omics_run_id:
        msg = "Missing required field: omics_run_id"
        logger.error(msg)
        return {
            'statusCode': 400,
            'error': 'ValidationError',
            'message': msg,
        }

    try:
        omics_client.cancel_run(id=omics_run_id)
        logger.info(f"Cancelled Omics run {omics_run_id} "
                    f"for WES run {wes_run_id}")
        return {
            'statusCode': 200,
            'omics_run_id': omics_run_id,
            'wes_run_id': wes_run_id,
            'message': 'Omics run cancelled successfully',
        }
    except Exception as e:
        logger.error(f"Error cancelling Omics run {omics_run_id}: {str(e)}")
        return {
            'statusCode': 500,
            'error': 'OmicsCancellationError',
            'message': str(e),
            'omics_run_id': omics_run_id,
            'wes_run_id': wes_run_id,
        }


def ga4ghwes_event_handler(event):
    if event.get('action') == 'submit_workflow':
        logger.info("Routing to workflow submission handler")
        response = submit_omics_run(event)
        _pingback_to_ga4ghwes(response, event)
        return response

    if event.get('action') == 'cancel_omics_run':
        logger.info("Routing to Omics run cancellation handler")
        return cancel_omics_run(event)

    return {
        'statusCode': 400,
        'error': 'UnknownAction',
        'message': f'Unknown Action in GA4GHWES Event Handler: '
                   f'{event.get("action")}'
    }
