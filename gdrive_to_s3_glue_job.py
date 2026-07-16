import sys
import json
import io
import time
import boto3
from datetime import datetime, timedelta, timezone
from awsglue.utils import getResolvedOptions

import requests
import jwt
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload
from google.oauth2 import credentials as oauth2_credentials

# NOTE: this job needs PyJWT, google-api-python-client, google-auth and
# requests on the Glue Python path. They are not part of Glue's base
# environment, so set the job parameter:
#   --additional-python-modules PyJWT==2.8.0,google-api-python-client==2.108.0,google-auth==2.23.4,requests==2.31.0

# Correct Google OAuth2 token endpoint (was "https://googleapis.com", which
# does not exist and made every token exchange fail).
TOKEN_ENDPOINT = "https://oauth2.googleapis.com/token"

# Read-only Drive scope (was the bogus "https://googleapis.com").
DRIVE_SCOPE = "https://www.googleapis.com/auth/drive.readonly"


def get_drive_access_token(creds_dict):
    now_epoch = int(time.time())
    payload = {
        "iss": creds_dict["client_email"],
        "scope": DRIVE_SCOPE,
        "aud": TOKEN_ENDPOINT,
        "iat": now_epoch,
        "exp": now_epoch + 3600,
    }

    headers = {}
    if "private_key_id" in creds_dict:
        headers["kid"] = creds_dict["private_key_id"]

    print("Signing token assertion locally using Service Account Private Key...")
    assertion_jwt = jwt.encode(payload, creds_dict["private_key"], algorithm="RS256", headers=headers)

    print("Exchanging signed assertion for an access token...")
    response = requests.post(
        TOKEN_ENDPOINT,
        data={
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
            "assertion": assertion_jwt
        },
        headers={"Content-Type": "application/x-www-form-urlencoded"}
    )

    if response.status_code != 200:
        raise RuntimeError(
            f"Google token gateway rejected request with Status Code: {response.status_code}. "
            f"Response: {response.text}"
        )

    token_data = response.json()
    if "access_token" not in token_data:
        raise RuntimeError(f"Token generation failed. API Endpoint payload response: {token_data}")

    return token_data["access_token"]


def list_modified_files(drive_service, folder_id, rfc3339_timestamp):
    query = f"'{folder_id}' in parents and modifiedTime > '{rfc3339_timestamp}' and trashed = false"
    print(f"Executing Google Drive query: {query}")

    # Page through all results — a single unpaginated call only ever reads
    # the first page (up to 100 files) and silently drops anything beyond.
    files = []
    page_token = None
    while True:
        results = drive_service.files().list(
            q=query,
            fields="nextPageToken, files(id, name, mimeType)",
            pageSize=1000,
            supportsAllDrives=True,
            includeItemsFromAllDrives=True,
            corpora="allDrives",
            pageToken=page_token,
        ).execute()
        files.extend(results.get('files', []))
        page_token = results.get('nextPageToken')
        if not page_token:
            break
    return files


def transfer_file(drive_service, s3_client, bucket, file):
    file_id = file['id']
    file_name = file['name']
    mime_type = file['mimeType']

    if 'google-apps' in mime_type:
        if 'document' in mime_type:
            request = drive_service.files().export_media(fileId=file_id, mimeType='application/pdf')
            file_name += '.pdf'
        elif 'spreadsheet' in mime_type:
            request = drive_service.files().export_media(fileId=file_id, mimeType='text/csv')
            file_name += '.csv'
        else:
            print(f"Skipping unsupported Google Workspace type: {mime_type}")
            return
    else:
        request = drive_service.files().get_media(fileId=file_id, supportsAllDrives=True)

    print(f"Downloading file: {file_name} (ID: {file_id})")

    file_buffer = io.BytesIO()
    downloader = MediaIoBaseDownload(file_buffer, request)
    done = False
    while not done:
        _, done = downloader.next_chunk()

    file_buffer.seek(0)

    # Drive names can contain "/", which would otherwise break the
    # intended raw/<name> S3 key hierarchy.
    safe_file_name = file_name.replace('/', '_')
    s3_key = f"raw/{safe_file_name}"

    print(f"Uploading directly to s3://{bucket}/{s3_key}")
    s3_client.upload_fileobj(file_buffer, bucket, s3_key)


def main():
    args = getResolvedOptions(sys.argv, ['SECRET_NAME', 'S3_BUCKET', 'GDRIVE_FOLDER_ID'])
    secret_name = args['SECRET_NAME']
    s3_bucket = args['S3_BUCKET']
    gdrive_folder_id = args['GDRIVE_FOLDER_ID']

    s3_client = boto3.client('s3')
    secrets_client = boto3.client('secretsmanager')

    print("Starting incremental Google Drive to S3 Glue sync...")

    now = datetime.now(timezone.utc)
    lookback_time = now - timedelta(minutes=30)
    rfc3339_timestamp = lookback_time.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'
    print(f"Incremental query window lookback timestamp: {rfc3339_timestamp}")

    secret_value = secrets_client.get_secret_value(SecretId=secret_name)
    creds_dict = json.loads(secret_value['SecretString'])

    access_token = get_drive_access_token(creds_dict)
    creds = oauth2_credentials.Credentials(token=access_token)
    print("OAuth2 Data Access token generated successfully.")

    drive_service = build('drive', 'v3', credentials=creds)

    files = list_modified_files(drive_service, gdrive_folder_id, rfc3339_timestamp)

    if not files:
        print("No new or modified files found in this window. Exiting successfully.")
        return

    print(f"Found {len(files)} new/modified file(s) to transfer.")

    success_count = 0
    failure_count = 0

    for file in files:
        try:
            transfer_file(drive_service, s3_client, s3_bucket, file)
            success_count += 1
        except Exception as exc:
            # Don't let one bad file abort the whole incremental batch.
            failure_count += 1
            print(f"ERROR: Failed to transfer file '{file.get('name')}' (ID: {file.get('id')}): {exc}")

    print(f"Incremental sync batch processing completed. Success: {success_count}, Failed: {failure_count}")

    if failure_count > 0 and success_count == 0:
        raise RuntimeError(f"All {failure_count} file transfer(s) failed.")


if __name__ == "__main__":
    main()
