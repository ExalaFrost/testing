"""
Database operations for BigQuery
"""
import os
import pandas as pd
from datetime import datetime, timedelta
from contextlib import asynccontextmanager
from google.cloud import bigquery
from typing import List, Dict, Any, Optional, AsyncGenerator
from utils import with_retry, get_today_date_ny, logger
from config import (
    SERVICE_ACCOUNT_PATH, PROJECT_ID, DATASET_ID,
    CREDENTIALS_TABLE, OUTPUT_TABLE, BATCH_SIZE
)


@asynccontextmanager
async def get_bigquery_client():
    """Context manager for BigQuery client with proper error handling"""
    client = None
    try:
        if not os.path.exists(SERVICE_ACCOUNT_PATH):
            raise FileNotFoundError(f"Service account file not found: {SERVICE_ACCOUNT_PATH}")

        client = bigquery.Client.from_service_account_json(SERVICE_ACCOUNT_PATH)
        yield client
    except Exception as e:
        logger.error(f"Failed to create BigQuery client: {e}")
        raise
    finally:
        if client:
            try:
                client.close()
            except Exception as e:
                logger.warning(f"Error closing BigQuery client: {e}")


@with_retry()
async def fetch_credentials_chunked(client, offset=0, limit=100, shutdown_event=None):
    """Fetch credentials from BigQuery in chunks with retry logic"""
    query = f"""
    SELECT Campaign, URL, Username, Password, ClientName, ClientID
    FROM `{PROJECT_ID}.{DATASET_ID}.{CREDENTIALS_TABLE}`
    ORDER BY Campaign, ClientID
    LIMIT {limit} OFFSET {offset}
    """
    query_job = client.query(query)
    results = query_job.result()
    return results


@with_retry()
async def fetch_campaigns(client, shutdown_event=None) -> List[str]:
    """Fetch unique campaigns from BigQuery"""
    query = f"""
    SELECT DISTINCT Campaign
    FROM `{PROJECT_ID}.{DATASET_ID}.{CREDENTIALS_TABLE}`
    WHERE Campaign IS NOT NULL
    ORDER BY Campaign
    """
    query_job = client.query(query)
    results = query_job.result()
    return [row.Campaign for row in results]


@with_retry()
async def fetch_credentials_by_campaign(client, campaign: str, shutdown_event=None):
    """Fetch credentials for a specific campaign"""
    query = f"""
    SELECT Campaign, URL, Username, Password, ClientName, ClientID
    FROM `{PROJECT_ID}.{DATASET_ID}.{CREDENTIALS_TABLE}`
    WHERE Campaign = '{campaign}'
    ORDER BY ClientID
    """
    query_job = client.query(query)
    results = query_job.result()
    return list(results)


async def get_all_credentials_by_campaign(shutdown_event) -> AsyncGenerator[tuple, None]:
    """Get all credentials grouped by campaign"""
    try:
        async with get_bigquery_client() as client:
            campaigns = await fetch_campaigns(client, shutdown_event)

            for campaign in campaigns:
                if shutdown_event.is_set():
                    return

                credentials_list = await fetch_credentials_by_campaign(client, campaign, shutdown_event)
                if credentials_list:
                    yield campaign, credentials_list

    except Exception as e:
        logger.error(f"Critical error in get_all_credentials_by_campaign: {e}")
        raise


@with_retry()
async def check_existing_hash(client, hash_value: str, shutdown_event=None) -> Optional[Dict[str, Any]]:
    """Check if a hash already exists in today's BigQuery records"""
    today = get_today_date_ny()
    tomorrow = today + timedelta(days=1)

    query = f"""
    SELECT LEAD, Date, ClientID, Campaign, LENGTH, HashValue
    FROM `{PROJECT_ID}.{DATASET_ID}.{OUTPUT_TABLE}`
    WHERE HashValue = '{hash_value}'
      AND Date >= '{today.strftime("%Y-%m-%d %H:%M:%S")}'
      AND Date < '{tomorrow.strftime("%Y-%m-%d %H:%M:%S")}'
    LIMIT 1
    """
    query_job = client.query(query)
    results = query_job.result()

    for row in results:
        return {
            'LEAD': row.LEAD,
            'Date': row.Date,
            'ClientID': row.ClientID,
            'Campaign': row.Campaign,
            'LENGTH': row.LENGTH,
            'HashValue': row.HashValue
        }
    return None


@with_retry()
async def update_record(client, hash_value: str, record_data: Dict[str, Any], shutdown_event=None) -> bool:
    """Update an existing record with new data"""
    if record_data.get('Length') is None:
        return False

    query = f"""
    UPDATE `{PROJECT_ID}.{DATASET_ID}.{OUTPUT_TABLE}`
    SET 
        STATUS = '{record_data['Status']}',
        PHONE = {record_data['Phone'] if record_data['Phone'] is not None else 'NULL'},
        INGROUP = '{record_data['Ingroup']}',
        LENGTH = {record_data['Length'] if record_data['Length'] is not None else 'NULL'}
    WHERE HashValue = '{hash_value}'
    """
    query_job = client.query(query)
    query_job.result()
    logger.info(f"Updated record with hash: {hash_value}")
    return True


@with_retry()
async def save_to_bigquery_batch(client, data_batch, shutdown_event=None):
    """Save a batch of records to BigQuery"""
    if not data_batch:
        return True

    # Create DataFrame for BigQuery
    bq_df = pd.DataFrame(data_batch)

    # Ensure proper data types
    if 'Phone' in bq_df.columns:
        bq_df['Phone'] = pd.to_numeric(bq_df['Phone'], errors='coerce').fillna(0).astype('int64')
        bq_df['Phone'] = bq_df['Phone'].replace(0, None)

    if 'Length' in bq_df.columns:
        bq_df['Length'] = pd.to_numeric(bq_df['Length'], errors='coerce').fillna(0).astype('int64')
        bq_df['Length'] = bq_df['Length'].replace(0, None)

    # Define the BigQuery table
    table_id = f'{PROJECT_ID}.{DATASET_ID}.{OUTPUT_TABLE}'

    # Load the DataFrame to BigQuery
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        autodetect=True
    )
    job = client.load_table_from_dataframe(bq_df, table_id, job_config=job_config)
    job.result()
    return True