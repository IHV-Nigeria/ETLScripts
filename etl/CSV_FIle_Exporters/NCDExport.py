import pandas as pd
from tqdm import tqdm
from datetime import datetime, date
from collections import OrderedDict
import os
import logging
import dao.mongodbdao as mongo_dao
import utils.demographicutils as demographicsutils
import formslib.artcommencementutil as artcommence
import formslib.hivenrollmentutil as hivenrollmentutils
import formslib.carecardutils as carecardutils
import formslib.pharmacyutils as pharmacyutils
import utils.encounterutils as encounterutils
import formslib.labutils as labutils
import formslib.eacutils as eacutils
import utils.obsutils as obsutils
import formslib.ctdutils as ctdutils
import utils.commonutils as commonutils
import dao.postgresdao as postgres_dao
from dao.config import MONGO_DATABASE_NAME


# Global cache to store facilities for O(1) lookup speed
_facility_cache = {}
ASPIRE_STATES = {"FCT", "KATSINA", "NASARAWA", "RIVERS"}
GC7_STATES = {"KWARA", "ANAMBRA", "EBONYI", "GOMBE"}
NCD_Facilities_datim_codes = ["E91YP7z3knH", "LmLBtmd8U43", "QsChxCxPcqL", "Vbs05uX6Y1i", "beyor8cvEjY", "cZejFgfeC75", "tyyZQSN5D4p", "uIi4K8uWO9w"]
PHC_Facilities_datim_codes = [
    "KZuTHOKjWwG", "qZmwoo3H62F", "GvAcMgdITxC", "MzCytx8YIJR",
    "CW3pQyyW4mc", "qIjWndeKXZq", "ICdkOHvCUgW", "dpkdTE4L9l1",
    "gHIPOF30a9F", "LpwpgWBHZR0", "wKH0DQEUFpI", "sQIWOYH7aGF",
    "JWxRzMCgQo6", "teAYgWqhGit", "Jvd5y9U8yMI", "gvUEfvgtJ95",
    "IAIrKgIdFUg", "AC85PHrGLPq", "xEytSJqElVY", "qXmgK5m4VaX",
    "PLT2H2gBSYT", "FuflWBrELyY", "cKDxPChHFCF", "D62rPjDOlCP",
    "gBbkJ5wBQqq", "A0ta1i6orqf", "BdGiK6cRTho", "Zn2wY00xAAe",
    "djfbPI3n1OQ", "qsS9YwrZSND", "kef3pIqRSsN", "BQXuCQIrKkZ",
    "tIs747BlDIu", "ae7yf6GzRsl", "tuynia9m3nq", "WXTrdUZkyke",
    "fpOBJBEXXGy", "CfgHRysxMXP", "QdywMJPubBx", "orysJSDUuqU",
    "Gq6VRX4SDTV", "MA9oxYM6KtP", "YVk6aoeOl9Z", "kvCBgdfgm0B",
    "JI8s1z5gpoc", "I5uopLtCGdv", "rgzdfVQ9AK2", "u4nsK8x6P0T",
    "IJ5PG1Bw2VW", "qib4fj60YVt", "piHoxArdkJx", "HaeGk76xBrx",
    "ijx91LFbWMZ", "k7O9aErToFP", "vaP8U6qfGIa", "qoM5d6LxtRm",
    "FY9Jon1iRLU", "k1b8RGXowza", "StdZqGX4NXD", "RbOZGOuyDlz",
    "n5I9w5PDkOc", "Ahcb9XhcWsi", "KaCdpgU73iu", "l79OCqShrlD",
    "LGQjlfgEZeY", "yC86zV8BNHN", "jEi2QgZlEfC", "Yq0F3u7p7fX",
    "aNkNOQjVs3o", "FTowClyX4hi", "VQNCQLUsMpe", "m5JBYmg2y9O",
    "T7wzarlqHRl", "SVYfCi7sPwh", "gCq0WqCmVqi", "EP1dUbwLtP4",
    "LnfdY78F2zL", "aGsUsTkttSl", "LYlPd52expn", "R48oGDJNgnv",
    "JqudjV9JqmP", "pJLOwOE8q9K", "UlX4JORbkIa", "eyvLB7sGLCi",
    "cEq4J2KblZf", "kNVBrpSSarY", "UeR5QcsCmvb", "nBkgFP6ol6e",
    "PbRh5MSdqkf", "UlDC8p3klui", "ZBFgkyECWkA", "sB8cWMd8QyO",
    "d8p2Bn2zyNC", "dIgL5MRZW07", "sPTIU3vUEd6", "a1NJaUQ6ydV",
    "KqlsnaLhICm", "sc1imOzTy4t", "BpdDwXvjnv2", "wF0endAxIJX",
    "cdGf7E0iVWK", "ikwzTS1qZPO", "h5StehEhtb8", "bn8DOikbEEI",
    "hgyAkSpLcLo", "O3aP7XpQF7p", "rdDoegrEtum", "Jj4IO088cM3",
    "tA9VHG3QhOC", "E82uS1Gnznn", "WYI87feZ4qB", "JiHYrcVKLu1",
    "ZVyH4YGTvGM", "bHgroUhbsqe", "J5bNl9I7Zao", "WKfFn4czH1v",
    "GUXd34TURNZ", "iIXcY9hO9pV", "Vp53teY94db", "Bp386GWe6cG",
    "XmHZEGimDTM", "JAwgztMuSEX", "fUNUMu5BYHG", "f9EYpOJXnW2",
    "Rx0f9PLrpxt", "BjlE93CNlhG", "P9buaLoYfV6", "WRIX0OX3q6e",
    "A6eUl9KA4XD", "cvb2P7zVKyD", "uIiPHxfusOL", "SXB1EwVEKff",
    "ELZiKtYXYYY", "zEA6UJ3Z2Dg", "yBFTsDiVfQ4",
]

# functions for DB insertion
def _to_naive_datetime(value):
    """
    Converts datetime/date values to naive datetime for safe comparisons.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo else value
    if isinstance(value, date):
        return datetime.combine(value, datetime.min.time())
    return None

def _extract_upsert_doc_key(doc):
    header = demographicsutils.get_message_header(doc)
    demographics = demographicsutils.get_patient_demographics(doc)
    return {
        "patientuuid": demographics.get("patientUuid"),
        "datimcode": header.get("facilityDatimCode"),
        "touchtime": _to_naive_datetime(header.get("touchTime"))
    }

def _prefilter_stale_docs_before_conversion(doc_batch, conn, return_valid_docs=True, touchtime_cache=None, cache_max_size=50000):
    """
    Prefilters stale docs in batch before expensive conversion by comparing touchtime.
    """
    keyed_docs = []
    invalid_key_count = 0

    for doc in doc_batch:
        key_data = _extract_upsert_doc_key(doc)
        patientuuid = key_data.get("patientuuid")
        datimcode = key_data.get("datimcode")
        if not patientuuid or not datimcode:
            invalid_key_count += 1
            continue
        keyed_docs.append((doc, patientuuid, datimcode, key_data.get("touchtime")))

    if not keyed_docs:
        return [], {"stale": 0, "invalid": invalid_key_count, "valid": 0}

    key_pairs = [(item[1], item[2]) for item in keyed_docs]
    existing_touchtime_map = {}

    # Query only keys not present in cache to reduce DB round-trips on duplicate keys.
    missing_key_pairs = []
    seen_missing = set()
    for patientuuid, datimcode in key_pairs:
        key_tuple = (patientuuid, datimcode)
        if touchtime_cache is not None and key_tuple in touchtime_cache:
            if isinstance(touchtime_cache, OrderedDict):
                touchtime_cache.move_to_end(key_tuple)
            existing_touchtime_map[key_tuple] = touchtime_cache[key_tuple]
            continue
        if key_tuple not in seen_missing:
            seen_missing.add(key_tuple)
            missing_key_pairs.append(key_tuple)

    if missing_key_pairs:
        fetched_map = postgres_dao.get_art_line_list_existing_touchtimes(conn, missing_key_pairs)
        for key_tuple in missing_key_pairs:
            cached_value = _to_naive_datetime(fetched_map.get(key_tuple))
            existing_touchtime_map[key_tuple] = cached_value
            if touchtime_cache is not None:
                touchtime_cache[key_tuple] = cached_value
                if isinstance(touchtime_cache, OrderedDict):
                    touchtime_cache.move_to_end(key_tuple)
                if len(touchtime_cache) > cache_max_size:
                    touchtime_cache.popitem(last=False)

    stale_count = 0
    valid_count = 0
    valid_docs = [] if return_valid_docs else None
    for doc, patientuuid, datimcode, incoming_touchtime in keyed_docs:
        key_tuple = (patientuuid, datimcode)
        existing_touchtime = _to_naive_datetime(existing_touchtime_map.get(key_tuple))

        # First-time records (not found in PostgreSQL) must always pass to upsert.
        if existing_touchtime is None:
            valid_count += 1
            if return_valid_docs:
                valid_docs.append(doc)
            continue

        if existing_touchtime is not None and incoming_touchtime is not None and incoming_touchtime <= existing_touchtime:
            stale_count += 1
            continue

        valid_count += 1
        if return_valid_docs:
            valid_docs.append(doc)

    return valid_docs or [], {"stale": stale_count, "invalid": invalid_key_count, "valid": valid_count}

def upsert_art_line_list_data(cutoff_datetime=None):
    logging.basicConfig(filename='etl_errors.log', level=logging.ERROR, format='%(asctime)s - %(levelname)s - %(message)s')

    db_name=MONGO_DATABASE_NAME
    #datims = ["LmLBtmd8U43"]
    db = mongo_dao.get_db_connection(db_name)
    size = mongo_dao.get_art_container_size(db,db_name)
    #cursor = mongo_dao.get_containers_by_datim_list(db,datims,db_name)
    #size = mongo_dao.get_container_by_datim_list_size(db,datims,db_name)
    conn=postgres_dao.connect_to_postgresqldb()
    if conn is None:
        print("Failed to connect to PostgreSQL. Data not saved.")
        return
    print(f"Processing {size} ART containers...")
    load_facility_cache(db, db_name)
    BATCH_SIZE = 2000 # Increased for 700k records
    doc_batch = []
    inserted_count = 0
    updated_count = 0
    skipped_count = 0
    prefilter_stale_count = 0
    prefilter_invalid_key_count = 0
    valid_doc_count = 0
    error_count = 0

    if cutoff_datetime is None:
        cutoff_datetime = datetime.now()


    try:
        # Phase 1: count valid/stale/invalid docs without holding valid docs in memory.
        cursor_phase_1 = mongo_dao.get_art_containers(db, db_name)[0]
        for doc in tqdm(cursor_phase_1, total=size, desc="Phase 1/2 - Filtering docs", unit="doc"):
            try:
                if not is_aspire_state(doc):
                    continue

                doc_batch.append(doc)
                if len(doc_batch) >= BATCH_SIZE:
                    _, prefilter_result = _prefilter_stale_docs_before_conversion(doc_batch, conn, return_valid_docs=False)
                    prefilter_stale_count += prefilter_result.get('stale', 0)
                    prefilter_invalid_key_count += prefilter_result.get('invalid', 0)
                    valid_doc_count += prefilter_result.get('valid', 0)
                    doc_batch.clear()
            except Exception as e:
                logging.error(f"Error during filtering phase: {e}")
                error_count += 1
                continue

        if doc_batch:
            _, prefilter_result = _prefilter_stale_docs_before_conversion(doc_batch, conn, return_valid_docs=False)
            prefilter_stale_count += prefilter_result.get('stale', 0)
            prefilter_invalid_key_count += prefilter_result.get('invalid', 0)
            valid_doc_count += prefilter_result.get('valid', 0)
            doc_batch.clear()

        # Phase 2: re-read cursor, stream valid docs and upsert in batches.
        cursor_phase_2 = mongo_dao.get_art_containers(db, db_name)[0]
        phase_2_touchtime_cache = OrderedDict()
        with tqdm(total=valid_doc_count, desc="Phase 2/2 - Upserting valid docs", unit="doc") as upsert_progress:
            for doc in cursor_phase_2:
                try:
                    if not is_aspire_state(doc):
                        continue

                    doc_batch.append(doc)
                    if len(doc_batch) < BATCH_SIZE:
                        continue

                    valid_batch_docs, _ = _prefilter_stale_docs_before_conversion(
                        doc_batch,
                        conn,
                        return_valid_docs=True,
                        touchtime_cache=phase_2_touchtime_cache,
                    )
                    doc_batch.clear()
                    if not valid_batch_docs:
                        continue

                    batch_list = [convert_doc_to_record(valid_doc, cutoff_datetime) for valid_doc in valid_batch_docs]
                    if batch_list:
                        result_arr = postgres_dao.batch_upsert_art_line_list(conn, batch_list)
                        inserted_count += result_arr.get('inserted', 0)
                        updated_count += result_arr.get('updated', 0)
                        skipped_count += result_arr.get('skipped', 0)
                    upsert_progress.update(len(valid_batch_docs))
                except Exception as e:
                    logging.error(f"Error during upsert phase: {e}")
                    error_count += 1
                    doc_batch.clear()
                    continue

            if doc_batch:
                try:
                    valid_batch_docs, _ = _prefilter_stale_docs_before_conversion(
                        doc_batch,
                        conn,
                        return_valid_docs=True,
                        touchtime_cache=phase_2_touchtime_cache,
                    )
                    doc_batch.clear()
                    if valid_batch_docs:
                        batch_list = [convert_doc_to_record(valid_doc, cutoff_datetime) for valid_doc in valid_batch_docs]
                        if batch_list:
                            result_arr = postgres_dao.batch_upsert_art_line_list(conn, batch_list)
                            inserted_count += result_arr.get('inserted', 0)
                            updated_count += result_arr.get('updated', 0)
                            skipped_count += result_arr.get('skipped', 0)
                        upsert_progress.update(len(valid_batch_docs))
                except Exception as e:
                    logging.error(f"Error during final upsert batch: {e}")
                    error_count += 1
    except Exception as e:
        logging.error(f"Critical error in upsert_art_line_list_data: {e}")

    finally:
        # ALWAYS close connections
        conn.close()
        # db.client.close() # Depending on your mongo_dao implementation
        total_skipped = skipped_count + prefilter_stale_count + prefilter_invalid_key_count
        print(f"\nETL Complete. Records Skipped: {total_skipped}. Records Inserted: {inserted_count}. Records Updated: {updated_count}")
        print(f"Prefiltered stale docs: {prefilter_stale_count}. Prefiltered invalid keys: {prefilter_invalid_key_count}. Upsert-level skips: {skipped_count}")
        print(f"Valid docs passed to upsert phase: {valid_doc_count}")
        print(f"Total batch errors during processing: {error_count}")

    print(f"\nBatch insert to postgresql completed. Total records processed: {size}")

def initialize_eac_line_list_data(cutoff_datetime=None):


    db_name=MONGO_DATABASE_NAME
    db = mongo_dao.get_db_connection(db_name)
    cursor, size = mongo_dao.get_art_containers(db,db_name)
    # size = mongo_dao.get_art_container_size(db,db_name)
    conn=postgres_dao.connect_to_postgresqldb()
    if conn is None:
        print("Failed to connect to PostgreSQL. Data not saved.")
        return
    print(f"Processing {size} ART containers...")
    load_facility_cache(db, db_name)
    BATCH_SIZE = 2000 # Increased for 700k records
    batch_list = []
    total_inserted = 0

    if cutoff_datetime is None:
        cutoff_datetime = datetime.now()
    previous_quarter_end_date = commonutils.get_previous_quarter_end_date(cutoff_datetime)


    try:
        #extracted_results = []
        for doc in tqdm(cursor, total=size, desc="NCD Line List ETL Progress"):


            if not is_aspire_state(doc):
                continue  # Skip this record and move to the next one

            record = convert_doc_to_record(doc, cutoff_datetime)
            batch_list.append(record)

            if len(batch_list) >= BATCH_SIZE:
                postgres_dao.save_to_postgres(conn, "eac_line_list", batch_list)
                total_inserted += len(batch_list)
                batch_list.clear() # clear() is slightly more memory efficient than []


        # Final Batch
        if batch_list:
            postgres_dao.save_to_postgres(conn, "eac_line_list", batch_list)
            total_inserted += len(batch_list)

    except Exception as e:
        print(f"Critical error during ETL: {e}")
        conn.rollback()
    finally:
        # ALWAYS close connections
        conn.close()
        # db.client.close() # Depending on your mongo_dao implementation
        print(f"\nETL Complete. Records Skipped:  Records Inserted: {total_inserted}")

    print(f"\nBatch insert to postgresql completed. Total records processed: {size}")

def convert_doc_to_record(doc, cutoff_datetime):
    """
    Converts a MongoDB document to a dictionary record for PostgreSQL insertion.
    This function is called for each document in the cursor.
    """
    # Extract necessary fields from the document using utility functions
    # and construct the record dictionary as shown in the main loop.
    # For brevity, this function is not fully implemented here, but it would
    # contain the same logic as the record construction in the main loop of initialize_art_line_list_data.
    if cutoff_datetime is None:
        cutoff_datetime = datetime.now()

    start_datetime = commonutils.normalize_clinical_date(datetime(2024, 10, 1))
    # end_datetime = commonutils.normalize_clinical_date(datetime.now())
    end_datetime = commonutils.normalize_clinical_date(datetime.now())


    header = demographicsutils.get_message_header(doc)
    datim_code = header.get("facilityDatimCode")
    demographics = demographicsutils.get_patient_demographics(doc)
    birthdate = commonutils.normalize_clinical_date(demographics.get("birthdate"))
    facility_info = get_facility_by_datim(datim_code)
    art_start_date = commonutils.normalize_clinical_date(artcommence.get_art_start_date(doc, cutoff_datetime))
    eac_1_date = commonutils.normalize_clinical_date(eacutils.get_eac_date(1, doc))
    last_eac_encounter=eacutils.get_last_eac_encounter(doc,cutoff_datetime)
    viral_load_before_first_eac_obs = labutils.get_last_viral_load_obs_before(doc, eac_1_date)
    viral_load_1_obs = labutils.get_nth_viral_load_obs(doc, 1, cutoff_datetime)
    viral_load_2_obs = labutils.get_nth_viral_load_obs(doc, 2, cutoff_datetime)
    viral_load_3_obs = labutils.get_nth_viral_load_obs(doc, 3, cutoff_datetime)
    #viral_load_1_obs = labutils.get_nth_viral_load_obs_of_last_x_viral_load_obs(doc, 1, 3,cutoff_datetime)
    #viral_load_2_obs = labutils.get_nth_viral_load_obs_of_last_x_viral_load_obs(doc, 2, 3,cutoff_datetime)
    #viral_load_3_obs = labutils.get_nth_viral_load_obs_of_last_x_viral_load_obs(doc, 3, 3,cutoff_datetime)

    current_viral_load_obs = labutils.get_last_viral_load_obs_before(doc, cutoff_datetime)
    #current_viral_load_obs = labutils.get_first_unsuppressed_viral_load_between_dates(doc, start_datetime, end_datetime)
    current_viral_load_obsdatetime = obsutils.getObsDatetimeFromObs(current_viral_load_obs) if current_viral_load_obs else None
    last_arv_pickup_obs = pharmacyutils.get_last_arv_obs(doc, cutoff_datetime)
    current_pregnancy_status_obs=carecardutils.get_current_pregnancy_status_obs(doc,cutoff_datetime)
    first_unsuppressed_viral_load_obs = labutils.get_first_unsuppressed_viral_load_between_dates(doc, start_datetime, end_datetime)
    first_unsuppressed_viral_load_value = obsutils.getValueNumericFromObs(first_unsuppressed_viral_load_obs) if first_unsuppressed_viral_load_obs else None
    first_unsuppressed_viral_load_datetime = obsutils.getObsDatetimeFromObs(first_unsuppressed_viral_load_obs) if first_unsuppressed_viral_load_obs else None
    last_eac_encounter_datetime = encounterutils.get_encounter_datetime(last_eac_encounter) if last_eac_encounter else None
    viral_load_after_last_eac_obs = labutils.get_first_viral_load_after_date(doc, last_eac_encounter_datetime) if last_eac_encounter_datetime else None
    viral_load_after_last_eac_value = obsutils.getValueNumericFromObs(viral_load_after_last_eac_obs) if viral_load_after_last_eac_obs else None
    viral_load_after_last_eac_datetime = obsutils.getObsDatetimeFromObs(viral_load_after_last_eac_obs) if viral_load_after_last_eac_obs else None
    regimen_after_last_eac_value = obsutils.getValueNumericFromObs(viral_load_after_last_eac_obs) if viral_load_after_last_eac_obs else None
    regimen_after_last_eac_datetime = obsutils.getObsDatetimeFromObs(viral_load_after_last_eac_obs) if viral_load_after_last_eac_obs else None


    record = {
        "touchtime": header.get("touchTime"),
        "State": facility_info.get("State") if facility_info else None,
        "LGA" : facility_info.get("LGA") if facility_info else None,
        "DatimCode" : header.get("facilityDatimCode"),
        "FacilityName": header.get("facilityName"),
        "UniqueID": demographicsutils.get_patient_identifier(4, doc),
        "HospitalNumber": demographicsutils.get_patient_identifier(5, doc),
        "Sex": demographics.get("gender"),
        "AgeAtARTStartYears": demographicsutils.get_age_art_start_years(doc, birthdate, art_start_date),
        "AgeAtARTStartMonths": demographicsutils.get_pediatric_age_art_start_months(doc, birthdate, art_start_date),
        "CurrentAgeYears": demographicsutils.get_current_age_at_date(doc,cutoff_datetime),
        "CurrentAgeMonths": demographicsutils.get_current_age_at_date_in_months(doc,cutoff_datetime),
        "DOB": birthdate,
        "CareEntryPoint": hivenrollmentutils.get_care_entry_point(doc,cutoff_datetime),
        "MonthsOnArt": demographicsutils.get_months_on_art(doc,art_start_date,cutoff_datetime),
        "DateTransferredIn": hivenrollmentutils.get_date_transferred_in(doc,cutoff_datetime),
        "TransferredInStatus": hivenrollmentutils.get_prior_art(doc,cutoff_datetime),
        "ArtStartDate": art_start_date,
        "LastPickupDate": pharmacyutils.get_last_arv_pickup_date(doc,cutoff_datetime),
        "LastVisitDate": encounterutils.get_last_encounter_date(doc,cutoff_datetime),
        "DaysOfARVRefill": pharmacyutils.get_last_drug_pickup_duration(doc,last_arv_pickup_obs),
        "PillBalance": pharmacyutils.get_pill_balance(doc,last_arv_pickup_obs),
        "PatientOutcome" : ctdutils.get_patient_outcome (doc,cutoff_datetime),
        "PatientOutcomeDate" : ctdutils.get_outcome_date (doc,cutoff_datetime),
        "CurrentArtStatus": pharmacyutils.get_current_art_status(doc,cutoff_datetime),
        "DispensingModality": pharmacyutils.get_last_dsd_model(doc,cutoff_datetime),
        "FacilityDispensingModality": pharmacyutils.get_facility_dsd_model(doc,cutoff_datetime),
        "DDDDispensingModality": pharmacyutils.get_ddd_dsd_model(doc,cutoff_datetime),
        "MMDType": pharmacyutils.get_mmd_type(doc,cutoff_datetime),
        "PharmacyNextAppointmentDate": pharmacyutils.get_pharmacy_next_appointment_date(doc, cutoff_datetime),
        "ClinicalNextAppointmentDate": carecardutils.get_clinical_next_appointment_date(doc,cutoff_datetime),
        "CurrentViralLoad": obsutils.getValueNumericFromObs(current_viral_load_obs),
        "ViralLoadEncounterDate": obsutils.getObsDatetimeFromObs(current_viral_load_obs),
        "ViralLoadSampleDate": obsutils.getValueDatetimeFromObs(labutils.get_sample_collection_date_obs_of_viral_load_obs(doc, current_viral_load_obs)),
        "ViralLoadIndication": obsutils.getVariableValueFromObs(labutils.get_viral_load_indication_obs_of_viral_load_obs(doc, current_viral_load_obs)),
        "LastSampleTakenDate": obsutils.getValueDatetimeFromObs(labutils.get_last_sample_taken_date_obs(doc,cutoff_datetime)),
        "ViralLoadBefore1stNCD": obsutils.getValueNumericFromObs(viral_load_before_first_eac_obs),
        "ViralLoadBefore1stNCDDate": obsutils.getObsDatetimeFromObs(viral_load_before_first_eac_obs),
        "ViralLoadBefore1stNCDSampleCollectionDate": obsutils.getValueDatetimeFromObs(labutils.get_sample_collection_date_obs_of_viral_load_obs(doc,viral_load_before_first_eac_obs)),
        "ViralLoadBefore1stNCDReportedDate": obsutils.getValueDatetimeFromObs(labutils.get_reported_date_obs_of_viral_load_obs(doc,viral_load_before_first_eac_obs)),
        "NCD1date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,1,current_viral_load_obsdatetime)),
        "NCD2date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,2,current_viral_load_obsdatetime)),
        "NCD3date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,3,current_viral_load_obsdatetime)),
        "NCD4date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,4,current_viral_load_obsdatetime)),
        "NCD5date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,5,current_viral_load_obsdatetime)),
        "NCD6date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,6,current_viral_load_obsdatetime)),
        "NCD7date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,7,current_viral_load_obsdatetime)),
        "NCD8date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,8,current_viral_load_obsdatetime)),
        "ViralLoad1": obsutils.getValueNumericFromObs(viral_load_1_obs),
        "ViralLoad1ReportedDate": obsutils.getValueDatetimeFromObs(labutils.get_reported_date_obs_of_viral_load_obs(doc, viral_load_1_obs)),
        "ViralLoad1SampleCollectionDate": obsutils.getValueDatetimeFromObs(labutils.get_sample_collection_date_obs_of_viral_load_obs(doc, viral_load_1_obs)),
        "ViralLoad2": obsutils.getValueNumericFromObs(viral_load_2_obs),
        "ViralLoad2ReportedDate": obsutils.getValueDatetimeFromObs(labutils.get_reported_date_obs_of_viral_load_obs(doc, viral_load_2_obs)),
        "ViralLoad2SampleCollectionDate": obsutils.getValueDatetimeFromObs(labutils.get_sample_collection_date_obs_of_viral_load_obs(doc, viral_load_2_obs)),
        "ViralLoad3": obsutils.getValueNumericFromObs(viral_load_3_obs),
        "ViralLoad3ReportedDate": obsutils.getValueDatetimeFromObs(labutils.get_reported_date_obs_of_viral_load_obs(doc, viral_load_3_obs)),
        "ViralLoad3SampleCollectionDate": obsutils.getValueDatetimeFromObs(labutils.get_sample_collection_date_obs_of_viral_load_obs(doc, viral_load_3_obs)),
        "CurrentRegimenLine": pharmacyutils.get_current_regimen_line(doc,cutoff_datetime) ,
        "CurrentRegimen": pharmacyutils.get_current_regimen(doc,cutoff_datetime),
        "SecondLineRegimenStartDate": pharmacyutils.get_min_second_line_regimen_date(doc,cutoff_datetime),
        "ThirdLineRegimenStartDate": pharmacyutils.get_min_third_line_regimen_date(doc,cutoff_datetime),
        "CurrentPregnancyStatus": obsutils.getVariableValueFromObs(current_pregnancy_status_obs),
        "CurrentPregnancyStatusDatetime": obsutils.getObsDatetimeFromObs(current_pregnancy_status_obs),
        "EDD": obsutils.getValueDatetimeFromObs(carecardutils.get_edd_for_last_pregnancy(doc,current_pregnancy_status_obs)),
        "LastNCDSessionType": eacutils.get_last_eac_session_type(doc,last_eac_encounter,cutoff_datetime),
        "LastNCDSessionDate": encounterutils.get_encounter_datetime (last_eac_encounter),
        "LastNCDBarriersToAdherence": eacutils.get_last_eac_barriers_to_adherence(doc,last_eac_encounter, cutoff_datetime),
        "LastNCDRegimenPlan": eacutils.get_last_eac_regimen_plan(doc, last_eac_encounter, cutoff_datetime),
        "LastNCDFollowupDate": eacutils.get_last_eac_followup_date(doc, last_eac_encounter, cutoff_datetime),
        "LastNCDAdherenceComments": eacutils.get_last_eac_comments(doc, last_eac_encounter, cutoff_datetime),
        "LastNCDReferral": eacutils.get_eac_referral(doc, last_eac_encounter, cutoff_datetime),
        "LastReferralSwitchCommitteeDate": eacutils.get_referral_switch_commitee_date(doc, last_eac_encounter, cutoff_datetime),
        "PatientUUID": demographicsutils.get_patient_demographics(doc).get("patientUuid"),
        "Quarter": commonutils.get_fy_and_quarter_from_date(
            obsutils.getObsDatetimeFromObs(current_viral_load_obs)), # type: ignore
        "firstUnsuppressedViralLoad": first_unsuppressed_viral_load_value,
        "firstUnsuppressedViralLoadDate": first_unsuppressed_viral_load_datetime,
        "viralLoadAfterLastNCD": viral_load_after_last_eac_value,
        "viralLoadAfterLastNCDDate": viral_load_after_last_eac_datetime,
        "regimenAfterNCD": regimen_after_last_eac_value,
        "regimenAfterNCDDate": regimen_after_last_eac_datetime

    }
    return record




def export_aspire_ncd_data(cutoff_datetime, filename=None):
    db_name=MONGO_DATABASE_NAME
    db = mongo_dao.get_db_connection(db_name)
    cursor, size = mongo_dao.get_containers_by_datim_list(db,datim_codes=PHC_Facilities_datim_codes, db_name=db_name)

    print(f"Processing {size} ART containers...")
    load_facility_cache(db, db_name)
    BATCH_SIZE = 1000
    batch_list = []

    cutoff_datetime1 = commonutils.normalize_clinical_date(datetime(2025, 10, 1)) if cutoff_datetime else None
    cutoff_datetime2 = commonutils.normalize_clinical_date(datetime(2026, 4, 1)) if cutoff_datetime else None


    # 1. Prepare the file path (create directory and name)
    full_path = prepare_filepath(filename)

    # Track if it's the first batch so we can write the CSV header
    is_first_batch = True

    #extracted_results = []
    for doc in tqdm(cursor, total=size, desc="ASPIRE NCD ETL Progress"):


        if not is_aspire_state(doc):
            continue  # Skip this record and move to the next one

        header = demographicsutils.get_message_header(doc)
        datim_code = header.get("facilityDatimCode")
        demographics = demographicsutils.get_patient_demographics(doc)
        birthdate = commonutils.normalize_clinical_date(demographics.get("birthdate"))
        facility_info = get_facility_by_datim(datim_code)
        art_start_date = commonutils.normalize_clinical_date(artcommence.get_art_start_date(doc, cutoff_datetime))
        viral_load_1_obs = labutils.get_nth_viral_load_obs(doc, 1, cutoff_datetime)
        viral_load_2_obs = labutils.get_nth_viral_load_obs(doc, 2, cutoff_datetime)
        viral_load_3_obs = labutils.get_nth_viral_load_obs(doc, 3, cutoff_datetime)

        initial_viral_load_obs = labutils.get_first_viral_load_obs(doc, cutoff_datetime)
        current_viral_load_obs = labutils.get_last_viral_load_obs_before(doc, cutoff_datetime)
        baseline_viral_load_obs = labutils.get_last_viral_load_obs_before(doc, cutoff_datetime1)
        midway_viral_load_obs = labutils.get_last_viral_load_obs_before(doc, cutoff_datetime2)


        State_Province = demographics.get("stateProvince")
        pregnancy_status_obs= carecardutils.get_current_pregnancy_status_obs(doc,cutoff_datetime)
        pregnancy_status=obsutils.getVariableValueFromObs(pregnancy_status_obs) if pregnancy_status_obs else None
        educational_status = hivenrollmentutils.get_last_education_level_obs(doc)
        height_obs = carecardutils.get_current_height_obs(doc,cutoff_datetime).get("valueNumeric") if carecardutils.get_current_height_obs(doc,cutoff_datetime) else None
        weight_obs = carecardutils.get_current_weight_obs(doc,cutoff_datetime).get("valueNumeric") if carecardutils.get_current_weight_obs(doc,cutoff_datetime) else None

        record = {
            "uuid": demographicsutils.get_patient_demographics(doc).get("patientUuid"),
            "UniqueID": demographicsutils.get_patient_identifier(4, doc),
            "State": facility_info.get("State") if facility_info else None,
            "DatimCode" : header.get("facilityDatimCode"),
            "LGA" : facility_info.get("LGA") if facility_info else None,
            "FacilityName": header.get("facilityName"),
            "PatientState": State_Province,
            "DOB": birthdate,
            "CurrentAgeYears": demographicsutils.get_current_age_at_date(doc,cutoff_datetime),
            "CurrentAgeMonths": demographicsutils.get_current_age_at_date_in_months(doc,cutoff_datetime),
            "Sex": demographics.get("gender"),
            "PregnancyStatus": pregnancy_status,
            "EducationalStatus": educational_status.get("variableValue") if educational_status else None,
            "LastPickupDate": pharmacyutils.get_last_arv_pickup_date(doc,cutoff_datetime),
            "InitialViralLoad": initial_viral_load_obs.get("valueNumeric") if initial_viral_load_obs else None,
            "InitialViralLoadDate": obsutils.getObsDatetimeFromObs(initial_viral_load_obs) if initial_viral_load_obs else None,
            "BaselineViralLoad": obsutils.getValueNumericFromObs(baseline_viral_load_obs),
            "BaselineViralLoadDate": obsutils.getObsDatetimeFromObs(baseline_viral_load_obs),
            "MidwayViralLoad": obsutils.getValueNumericFromObs(midway_viral_load_obs),
            "MidwayViralLoadDate": obsutils.getObsDatetimeFromObs(midway_viral_load_obs),
            "CurrentViralLoad": obsutils.getValueNumericFromObs(current_viral_load_obs),
            "ViralLoadSampleDate": obsutils.getValueDatetimeFromObs(labutils.get_sample_collection_date_obs_of_viral_load_obs(doc, current_viral_load_obs)),
            "MaritalStatus": hivenrollmentutils.get_last_marital_status_obs(doc).get("variableValue") if hivenrollmentutils.get_last_marital_status_obs(doc) else None,
            "Weight": weight_obs,
            "Height": height_obs,
            "CurrentRegimen": pharmacyutils.get_current_regimen(doc,cutoff_datetime),
            "ArtStartDate": art_start_date,
            "TBStatus": carecardutils.get_current_tb_status_obs(doc,cutoff_datetime).get("variableValue") if carecardutils.get_current_tb_status_obs(doc,cutoff_datetime) else None,
            "FunctionalStatus": carecardutils.get_functional_status_obs(doc,cutoff_datetime).get("variableValue") if carecardutils.get_functional_status_obs(doc,cutoff_datetime) else None,
            "Temperature": carecardutils.get_current_temperature_obs(doc,cutoff_datetime).get("valueNumeric") if carecardutils.get_current_temperature_obs(doc,cutoff_datetime) else None,
            "Systolic": carecardutils.get_current_systolic_bp_obs(doc,cutoff_datetime).get("valueNumeric") if carecardutils.get_current_systolic_bp_obs(doc,cutoff_datetime) else None,
            "Diastolic": carecardutils.get_current_diastolic_bp_obs(doc,cutoff_datetime).get("valueNumeric") if carecardutils.get_current_diastolic_bp_obs(doc,cutoff_datetime) else None,
            "BMI": carecardutils.get_current_bmi_obs(doc,cutoff_datetime).get("valueNumeric") if carecardutils.get_current_bmi_obs(doc,cutoff_datetime) else None,
            "OtherTestsOrder": "",
            "LastViralLoad": obsutils.getValueNumericFromObs(viral_load_1_obs) if viral_load_1_obs else None,
            "LastViralLoadDate": obsutils.getObsDatetimeFromObs(viral_load_1_obs) if viral_load_1_obs else None,
            "SecondtoLastViralLoad": obsutils.getValueNumericFromObs(viral_load_2_obs) if viral_load_2_obs else None,
            "SecondtoLastViralLoadDate": obsutils.getObsDatetimeFromObs(viral_load_2_obs) if viral_load_2_obs else None,
            "ThirdtoLastViralLoad": obsutils.getValueNumericFromObs(viral_load_3_obs) if viral_load_3_obs else None,
            "ThirdtoLastViralLoadDate": obsutils.getObsDatetimeFromObs(viral_load_3_obs) if viral_load_3_obs else None,



        }
        batch_list.append(record)

        if len(batch_list) >= BATCH_SIZE:
            save_batch_to_csv(batch_list, full_path, is_first_batch)
            batch_list = [] # Clear memory
            is_first_batch = False # Next batches append without headers


    # 3. Save any remaining records (the last partial batch)
    if batch_list:
        save_batch_to_csv(batch_list, full_path, is_first_batch)

    #df = pd.DataFrame(extracted_results)
    #print(f"Found {len(df)} matching records.")
    #print(df.head(20))
    #return export_dataframe(df, filename)
    db.client.close()
    print(f"\nFinal export complete. Total records processed: {size}")
    print(f"File saved to: {full_path}")
    return full_path

def export_gf_ncd_data(cutoff_datetime=None, filename=None):
    db_name=MONGO_DATABASE_NAME
    db = mongo_dao.get_db_connection(db_name)
    cursor, size = mongo_dao.get_art_containers(db, db_name)
    print(f"Processing {size} ART containers...")
    load_facility_cache(db, db_name)
    BATCH_SIZE = 1000
    batch_list = []

    # cutoff_datetime = commonutils.normalize_clinical_date(datetime(2024, 10, 1)) if cutoff_datetime else None

    start_datetime = commonutils.normalize_clinical_date(datetime(2024, 10, 1))
    # end_datetime = commonutils.normalize_clinical_date(datetime.now())
    end_datetime = commonutils.normalize_clinical_date(datetime.now())

    # 1. Prepare the file path (create directory and name)
    full_path = prepare_filepath(filename)

    # Track if it's the first batch so we can write the CSV header
    is_first_batch = True

    #extracted_results = []
    for doc in tqdm(cursor, total=size, desc="GF NCD ETL Progress"):


        if not is_gc7_state(doc):
            continue  # Skip this record and move to the next one

        header = demographicsutils.get_message_header(doc)
        datim_code = header.get("facilityDatimCode")
        demographics = demographicsutils.get_patient_demographics(doc)
        birthdate = commonutils.normalize_clinical_date(demographics.get("birthdate"))
        facility_info = get_facility_by_datim(datim_code)
        art_start_date = commonutils.normalize_clinical_date(artcommence.get_art_start_date(doc, cutoff_datetime))
        eac_1_date = commonutils.normalize_clinical_date(eacutils.get_eac_date(1, doc))
        last_eac_encounter=eacutils.get_last_eac_encounter(doc,cutoff_datetime)
        viral_load_before_first_eac_obs = labutils.get_last_viral_load_obs_before(doc, eac_1_date)
        viral_load_1_obs = labutils.get_nth_viral_load_obs(doc, 1, cutoff_datetime)
        viral_load_2_obs = labutils.get_nth_viral_load_obs(doc, 2, cutoff_datetime)
        viral_load_3_obs = labutils.get_nth_viral_load_obs(doc, 3, cutoff_datetime)

        current_viral_load_obs = labutils.get_last_viral_load_obs_before(doc, cutoff_datetime)
        #current_viral_load_obs = labutils.get_first_unsuppressed_viral_load_between_dates(doc, start_datetime, end_datetime)
        current_viral_load_obsdatetime = obsutils.getObsDatetimeFromObs(current_viral_load_obs) if current_viral_load_obs else None
        last_arv_pickup_obs = pharmacyutils.get_last_arv_obs(doc, cutoff_datetime)
        current_pregnancy_status_obs=carecardutils.get_current_pregnancy_status_obs(doc,cutoff_datetime)
        first_unsuppressed_viral_load_obs = labutils.get_first_unsuppressed_viral_load_between_dates(doc, start_datetime, end_datetime)
        first_unsuppressed_viral_load_value = obsutils.getValueNumericFromObs(first_unsuppressed_viral_load_obs) if first_unsuppressed_viral_load_obs else None
        first_unsuppressed_viral_load_datetime = obsutils.getObsDatetimeFromObs(first_unsuppressed_viral_load_obs) if first_unsuppressed_viral_load_obs else None
        last_eac_encounter_datetime = encounterutils.get_encounter_datetime(last_eac_encounter) if last_eac_encounter else None
        viral_load_after_last_eac_obs = labutils.get_first_viral_load_after_date(doc, last_eac_encounter_datetime) if last_eac_encounter_datetime else None
        viral_load_after_last_eac_value = obsutils.getValueNumericFromObs(viral_load_after_last_eac_obs) if viral_load_after_last_eac_obs else None
        viral_load_after_last_eac_datetime = obsutils.getObsDatetimeFromObs(viral_load_after_last_eac_obs) if viral_load_after_last_eac_obs else None
        regimen_after_last_eac_value = obsutils.getValueNumericFromObs(viral_load_after_last_eac_obs) if viral_load_after_last_eac_obs else None
        regimen_after_last_eac_datetime = obsutils.getObsDatetimeFromObs(viral_load_after_last_eac_obs) if viral_load_after_last_eac_obs else None

        kptype_obs = obsutils.get_last_obs_before_date(doc=doc, form_id=10, concept_id=166369, cutoff_datetime=cutoff_datetime)
        kp_type = obsutils.getVariableValueFromObs(kptype_obs) if kptype_obs else None

        record = {
            "touchtime": header.get("touchTime"),
            "State": facility_info.get("State") if facility_info else None,
            "LGA" : facility_info.get("LGA") if facility_info else None,
            "DatimCode" : header.get("facilityDatimCode"),
            "FacilityName": header.get("facilityName"),
            "UniqueID": demographicsutils.get_patient_identifier(4, doc),
            "HospitalNumber": demographicsutils.get_patient_identifier(5, doc),
            "Sex": demographics.get("gender"),
            "AgeAtARTStartYears": demographicsutils.get_age_art_start_years(doc, birthdate, art_start_date),
            "AgeAtARTStartMonths": demographicsutils.get_pediatric_age_art_start_months(doc, birthdate, art_start_date),
            "CurrentAgeYears": demographicsutils.get_current_age_at_date(doc,cutoff_datetime),
            "CurrentAgeMonths": demographicsutils.get_current_age_at_date_in_months(doc,cutoff_datetime),
            "DOB": birthdate,
            "CareEntryPoint": hivenrollmentutils.get_care_entry_point(doc,cutoff_datetime),
            "MonthsOnArt": demographicsutils.get_months_on_art(doc,art_start_date,cutoff_datetime),
            "DateTransferredIn": hivenrollmentutils.get_date_transferred_in(doc,cutoff_datetime),
            "TransferredInStatus": hivenrollmentutils.get_prior_art(doc,cutoff_datetime),
            "ArtStartDate": art_start_date,
            "KPType": kp_type,
            "LastPickupDate": pharmacyutils.get_last_arv_pickup_date(doc,cutoff_datetime),
            "LastVisitDate": encounterutils.get_last_encounter_date(doc,cutoff_datetime),
            "DaysOfARVRefill": pharmacyutils.get_last_drug_pickup_duration(doc,last_arv_pickup_obs),
            "PillBalance": pharmacyutils.get_pill_balance(doc,last_arv_pickup_obs),
            "PatientOutcome" : ctdutils.get_patient_outcome (doc,cutoff_datetime),
            "PatientOutcomeDate" : ctdutils.get_outcome_date (doc,cutoff_datetime),
            "CurrentArtStatus": pharmacyutils.get_current_art_status(doc,cutoff_datetime),
            "DispensingModality": pharmacyutils.get_last_dsd_model(doc,cutoff_datetime),
            "FacilityDispensingModality": pharmacyutils.get_facility_dsd_model(doc,cutoff_datetime),
            "DDDDispensingModality": pharmacyutils.get_ddd_dsd_model(doc,cutoff_datetime),
            "MMDType": pharmacyutils.get_mmd_type(doc,cutoff_datetime),
            "PharmacyNextAppointmentDate": pharmacyutils.get_pharmacy_next_appointment_date(doc, cutoff_datetime),
            "ClinicalNextAppointmentDate": carecardutils.get_clinical_next_appointment_date(doc,cutoff_datetime),
            "CurrentViralLoad": obsutils.getValueNumericFromObs(current_viral_load_obs),
            "ViralLoadEncounterDate": obsutils.getObsDatetimeFromObs(current_viral_load_obs),
            "ViralLoadSampleDate": obsutils.getValueDatetimeFromObs(labutils.get_sample_collection_date_obs_of_viral_load_obs(doc, current_viral_load_obs)),
            "ViralLoadIndication": obsutils.getVariableValueFromObs(labutils.get_viral_load_indication_obs_of_viral_load_obs(doc, current_viral_load_obs)),
            "LastSampleTakenDate": obsutils.getValueDatetimeFromObs(labutils.get_last_sample_taken_date_obs(doc,cutoff_datetime)),
            "ViralLoadBefore1stNCD": obsutils.getValueNumericFromObs(viral_load_before_first_eac_obs),
            "ViralLoadBefore1stNCDDate": obsutils.getObsDatetimeFromObs(viral_load_before_first_eac_obs),
            "ViralLoadBefore1stNCDSampleCollectionDate": obsutils.getValueDatetimeFromObs(labutils.get_sample_collection_date_obs_of_viral_load_obs(doc,viral_load_before_first_eac_obs)),
            "ViralLoadBefore1stNCDReportedDate": obsutils.getValueDatetimeFromObs(labutils.get_reported_date_obs_of_viral_load_obs(doc,viral_load_before_first_eac_obs)),
            "NCD1date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,1,current_viral_load_obsdatetime)),
            "NCD2date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,2,current_viral_load_obsdatetime)),
            "NCD3date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,3,current_viral_load_obsdatetime)),
            "NCD4date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,4,current_viral_load_obsdatetime)),
            "NCD5date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,5,current_viral_load_obsdatetime)),
            "NCD6date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,6,current_viral_load_obsdatetime)),
            "NCD7date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,7,current_viral_load_obsdatetime)),
            "NCD8date": encounterutils.get_encounter_datetime(eacutils.get_nth_eac_after_date(doc,8,current_viral_load_obsdatetime)),
            "ViralLoad1": obsutils.getValueNumericFromObs(viral_load_1_obs),
            "ViralLoad1ReportedDate": obsutils.getValueDatetimeFromObs(labutils.get_reported_date_obs_of_viral_load_obs(doc, viral_load_1_obs)),
            "ViralLoad1SampleCollectionDate": obsutils.getValueDatetimeFromObs(labutils.get_sample_collection_date_obs_of_viral_load_obs(doc, viral_load_1_obs)),
            "ViralLoad2": obsutils.getValueNumericFromObs(viral_load_2_obs),
            "ViralLoad2ReportedDate": obsutils.getValueDatetimeFromObs(labutils.get_reported_date_obs_of_viral_load_obs(doc, viral_load_2_obs)),
            "ViralLoad2SampleCollectionDate": obsutils.getValueDatetimeFromObs(labutils.get_sample_collection_date_obs_of_viral_load_obs(doc, viral_load_2_obs)),
            "ViralLoad3": obsutils.getValueNumericFromObs(viral_load_3_obs),
            "ViralLoad3ReportedDate": obsutils.getValueDatetimeFromObs(labutils.get_reported_date_obs_of_viral_load_obs(doc, viral_load_3_obs)),
            "ViralLoad3SampleCollectionDate": obsutils.getValueDatetimeFromObs(labutils.get_sample_collection_date_obs_of_viral_load_obs(doc, viral_load_3_obs)),
            "CurrentRegimenLine": pharmacyutils.get_current_regimen_line(doc,cutoff_datetime) ,
            "CurrentRegimen": pharmacyutils.get_current_regimen(doc,cutoff_datetime),
            "SecondLineRegimenStartDate": pharmacyutils.get_min_second_line_regimen_date(doc,cutoff_datetime),
            "ThirdLineRegimenStartDate": pharmacyutils.get_min_third_line_regimen_date(doc,cutoff_datetime),
            "CurrentPregnancyStatus": obsutils.getVariableValueFromObs(current_pregnancy_status_obs),
            "CurrentPregnancyStatusDatetime": obsutils.getObsDatetimeFromObs(current_pregnancy_status_obs),
            "EDD": obsutils.getValueDatetimeFromObs(carecardutils.get_edd_for_last_pregnancy(doc,current_pregnancy_status_obs)),
            "LastNCDSessionType": eacutils.get_last_eac_session_type(doc,last_eac_encounter,cutoff_datetime),
            "LastNCDSessionDate": encounterutils.get_encounter_datetime (last_eac_encounter),
            "LastNCDBarriersToAdherence": eacutils.get_last_eac_barriers_to_adherence(doc,last_eac_encounter, cutoff_datetime),
            "LastNCDRegimenPlan": eacutils.get_last_eac_regimen_plan(doc, last_eac_encounter, cutoff_datetime),
            "LastNCDFollowupDate": eacutils.get_last_eac_followup_date(doc, last_eac_encounter, cutoff_datetime),
            "LastNCDAdherenceComments": eacutils.get_last_eac_comments(doc, last_eac_encounter, cutoff_datetime),
            "LastNCDReferral": eacutils.get_eac_referral(doc, last_eac_encounter, cutoff_datetime),
            "LastReferralSwitchCommitteeDate": eacutils.get_referral_switch_commitee_date(doc, last_eac_encounter, cutoff_datetime),
            "PatientUUID": demographicsutils.get_patient_demographics(doc).get("patientUuid"),
            "Quarter": commonutils.get_fy_and_quarter_from_date(
                obsutils.getObsDatetimeFromObs(current_viral_load_obs)), # type: ignore
            "firstUnsuppressedViralLoad": first_unsuppressed_viral_load_value,
            "firstUnsuppressedViralLoadDate": first_unsuppressed_viral_load_datetime,
            "viralLoadAfterLastNCD": viral_load_after_last_eac_value,
            "viralLoadAfterLastNCDDate": viral_load_after_last_eac_datetime,
            "regimenAfterNCD": regimen_after_last_eac_value,
            "regimenAfterNCDDate": regimen_after_last_eac_datetime


        }
        batch_list.append(record)

        if len(batch_list) >= BATCH_SIZE:
            save_batch_to_csv(batch_list, full_path, is_first_batch)
            batch_list = [] # Clear memory
            is_first_batch = False # Next batches append without headers


    # 3. Save any remaining records (the last partial batch)
    if batch_list:
        save_batch_to_csv(batch_list, full_path, is_first_batch)

    #df = pd.DataFrame(extracted_results)
    #print(f"Found {len(df)} matching records.")
    #print(df.head(20))
    #return export_dataframe(df, filename)
    db.client.close()
    print(f"\nFinal export complete. Total records processed: {size}")
    print(f"File saved to: {full_path}")
    return full_path


def prepare_filepath(filename=None):
    """Creates the directory and generates the full path for the CSV."""
    output_dir = './output'
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    if filename:
        if not filename.endswith('.csv'):
            filename = f"{filename}_{timestamp}.csv"
    else:
        filename = f"NCDExport_{timestamp}.csv"

    return os.path.join(output_dir, filename)


def save_batch_to_csv(batch_data, full_path, write_header):
    """Writes a single batch of data to the CSV file."""
    df = pd.DataFrame(batch_data)
    # mode='a' means Append
    # header=write_header ensures the column names only appear at the top
    df.to_csv(full_path, mode='a', index=False, header=write_header)

def load_facility_cache(db, db_name=MONGO_DATABASE_NAME):
    """
    Loads all facilities into a dictionary indexed by DATIM code.
    Run this once at the start of your ETL.
    """
    global _facility_cache
    facilities = mongo_dao.get_all_facilities(db, db_name)
    # Create a dictionary: { "DATIM_CODE": {full_json_metadata} }
    _facility_cache = {f.get("DATIM"): f for f in facilities if f.get("DATIM")}
    print(f"Loaded {len(_facility_cache)} facilities into memory cache.")

def get_facility_by_datim(datim_code):
    """
    Returns the full facility JSON for a given DATIM code.
    Returns None if the code is not found.
    """
    return _facility_cache.get(datim_code)

# check if document belongs to a facility in ASPIRE states (FCT,Katsina,Nasarawa,Rivers) ignore casing and whitespace
def is_aspire_state(doc):
    header = demographicsutils.get_message_header(doc)
    datim_code = header.get("facilityDatimCode")

    if not datim_code:
        return False
    facility = get_facility_by_datim(datim_code)

    if facility is None:
        return False
    if facility:
        state = facility.get("State", "").strip().upper()
        return state in ASPIRE_STATES
    return False

def is_gc7_state(doc):
    header = demographicsutils.get_message_header(doc)
    datim_code = header.get("facilityDatimCode")

    if not datim_code:
        return False
    facility = get_facility_by_datim(datim_code)

    if facility is None:
        return False
    if facility:
        state = facility.get("State", "").strip().upper()
        return state in GC7_STATES
    return False