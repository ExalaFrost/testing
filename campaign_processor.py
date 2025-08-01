"""
Campaign processing module - processes all clients within a single campaign
"""
import asyncio
from typing import List, Any
import aiohttp
from urllib.parse import urlparse

from utils import (
    generate_hash, get_lead_details_url,
    update_csv_url_with_today_date, logger
)
from database import (
    get_bigquery_client, check_existing_hash,
    update_record, save_to_bigquery_batch
)
from data_fetcher import (
    download_csv_tempfile, process_csv_chunks,
    process_lead_batch
)
from config import (
    CONCURRENT_REQUESTS, DB_BATCH_SIZE,
    HTTP_TIMEOUT, CONNECT_TIMEOUT
)


async def process_client_credentials(session, client, credentials, shutdown_event):
    """Process leads for a single client's credentials"""
    campaign = credentials.Campaign
    csv_url = credentials.URL
    username = credentials.Username
    password = credentials.Password
    client_name = credentials.ClientName
    client_id = credentials.ClientID

    logger.info(f"Processing ClientID: {client_id} - {client_name}")

    try:
        if shutdown_event.is_set():
            return 0

        # Test connectivity first
        try:
            parsed_url = urlparse(csv_url)
            base_url = f"{parsed_url.scheme}://{parsed_url.netloc}"
            auth = aiohttp.BasicAuth(username, password)

            test_timeout = aiohttp.ClientTimeout(total=CONNECT_TIMEOUT, connect=15)
            use_ssl = base_url.startswith('https://')
            async with session.head(base_url, auth=auth, ssl=use_ssl, timeout=test_timeout) as response:
                pass
            logger.debug(f"Connectivity test passed for {client_id}")
        except Exception as e:
            logger.warning(f"Connectivity test failed for {client_id}: {type(e).__name__}. Proceeding anyway...")

        lead_details_url_template = get_lead_details_url(csv_url)
        current_csv_url = update_csv_url_with_today_date(csv_url)

        async with download_csv_tempfile(session, current_csv_url, username, password, shutdown_event) as csv_path:
            if not csv_path or shutdown_event.is_set():
                return 0

            lead_data = await process_csv_chunks(csv_path, shutdown_event)

            processed_count = 0
            if lead_data and not shutdown_event.is_set():
                processed_count = await process_leads(
                    session, client, campaign, lead_details_url_template,
                    username, password, client_name, client_id, lead_data, shutdown_event
                )

            return processed_count

    except (aiohttp.ClientConnectorError, aiohttp.ClientTimeout,
            aiohttp.ServerTimeoutError, asyncio.TimeoutError,
            ConnectionResetError, OSError) as e:
        logger.error(f"Network error processing client {client_id}: {type(e).__name__} - {e}")
        logger.info(f"Skipping client {client_id} due to network issues")
        return 0
    except Exception as e:
        logger.error(f"Error processing client {client_id}: {e}")
        return 0


async def process_leads(session, client, campaign, lead_details_url_template,
                       username, password, client_name, client_id, lead_data, shutdown_event):
    """Process leads with their datetimes in concurrent batches"""
    if not lead_data or shutdown_event.is_set():
        logger.info(f"No valid leads to process for ClientID {client_id}")
        return 0

    processed_count = 0
    total_leads = len(lead_data)
    db_batch = []

    try:
        # Process leads in concurrent batches
        for i in range(0, len(lead_data), CONCURRENT_REQUESTS):
            if shutdown_event.is_set():
                break

            batch_data = lead_data[i:i + CONCURRENT_REQUESTS]

            # Process this batch concurrently
            logger.info(f"Processing batch {i // CONCURRENT_REQUESTS + 1} with {len(batch_data)} leads")
            records = await process_lead_batch(
                session, lead_details_url_template, username, password,
                batch_data, campaign, client_id, shutdown_event
            )

            # Check each record against existing hashes
            for record in records:
                if shutdown_event.is_set():
                    break

                try:
                    # Generate hash for this record
                    hash_value = generate_hash(
                        record['Lead'], record['Date'], client_id, campaign
                    )
                    record['HashValue'] = hash_value

                    existing_record = await check_existing_hash(client, hash_value, shutdown_event)

                    if existing_record:
                        # Record with this hash already exists
                        if existing_record['LENGTH'] is not None:
                            # Skip if length already exists
                            logger.debug(f"Skipping lead {record['Lead']} - already exists with length")
                            continue
                        else:
                            # Update if we now have length
                            if record['Length'] is not None:
                                await update_record(client, hash_value, record, shutdown_event)
                                processed_count += 1
                                logger.info(f"Updated record for lead {record['Lead']} with length")
                    else:
                        # New record - add to batch
                        db_batch.append({
                            'Date': record['Date'],
                            'Campaign': campaign,
                            'ClientName': client_name,
                            'ClientID': client_id,
                            'LEAD': record['Lead'],
                            'PHONE': record['Phone'],
                            'STATUS': record['Status'],
                            'INGROUP': record['Ingroup'],
                            'LENGTH': record['Length'],
                            'HashValue': record['HashValue']
                        })

                        # Save to DB when batch size reached
                        if len(db_batch) >= DB_BATCH_SIZE:
                            if await save_to_bigquery_batch(client, db_batch, shutdown_event):
                                processed_count += len(db_batch)
                                logger.info(
                                    f"Saved {len(db_batch)} new records to DB (total: {processed_count}/{total_leads})"
                                )
                            db_batch = []
                except Exception as e:
                    logger.error(f"Error processing record for lead {record.get('Lead', 'unknown')}: {e}")
                    continue

        # Save any remaining records
        if db_batch and not shutdown_event.is_set():
            if await save_to_bigquery_batch(client, db_batch, shutdown_event):
                processed_count += len(db_batch)
                logger.info(
                    f"Saved final batch of {len(db_batch)} new records to DB (total: {processed_count}/{total_leads})"
                )

    except Exception as e:
        logger.error(f"Error in process_leads for client {client_id}: {e}")

    logger.info(f"Completed processing for ClientID {client_id}. Processed {processed_count}/{total_leads} leads")
    return processed_count


async def process_campaign(campaign: str, credentials_list: List[Any], shutdown_event):
    """Process all clients in a single campaign"""
    logger.info(f"Starting campaign processing: {campaign} with {len(credentials_list)} clients")

    timeout = aiohttp.ClientTimeout(total=HTTP_TIMEOUT)
    connector = aiohttp.TCPConnector(limit=CONCURRENT_REQUESTS, limit_per_host=5)

    total_processed = 0

    try:
        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
            async with get_bigquery_client() as bq_client:

                # Process clients sequentially within the campaign
                # (but campaigns run in parallel via multiprocessing)
                for credentials in credentials_list:
                    if shutdown_event.is_set():
                        break

                    try:
                        processed_count = await process_client_credentials(
                            session, bq_client, credentials, shutdown_event
                        )
                        total_processed += processed_count

                        # Small delay between clients to prevent overwhelming
                        await asyncio.sleep(1)

                    except Exception as e:
                        logger.error(f"Error processing client {credentials.ClientID} in campaign {campaign}: {e}")
                        continue

    except Exception as e:
        logger.error(f"Error in campaign {campaign}: {e}")

    logger.info(f"Campaign {campaign} completed. Total processed: {total_processed}")
    return total_processed