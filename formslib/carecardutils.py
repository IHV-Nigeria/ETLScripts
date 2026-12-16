from typing import Optional
from datetime import datetime, date
from utils import commonutils
import utils.obsutils as obsutils

from utils.obsutils import get_first_obs

# Constants on Care Card
CARE_CARD_FORM_ID = 14

# Care Card Concept IDs

PREGNANCY_STATUS_CONCEPT_ID = 165050
LMP_DATE_CONCEPT_ID = 1427
GESTATION_WEEKS_CONCEPT_ID = 1438
EDD_CONCEPT_ID = 5596
WEIGHT_KG_CONCEPT_ID = 5089
HEIGHT_CM_CONCEPT_ID = 5090
TEMPERATURE_CONCEPT_ID = 5088
SYSTOLIC_BP_CONCEPT_ID = 5085
DIASTOLIC_BP_CONCEPT_ID = 5086
BMI_CONCEPT_ID = 1343
MUAC_CHILD_CONCEPT_ID = 165935
FAMILY_PLANNING_METHOD_CONCEPT_ID = 374
FUNCTIONAL_STATUS_CONCEPT_ID = 165039
WHO_STAGE_CONCEPT_ID = 5356
TB_STATUS_CONCEPT_ID = 1659
TB_DISEASE_DIAGNOSED_CONCEPT_ID = 1661

CURRENT_REGIMEN_LINE_CONCEPT_ID =  	165708
CHILD_2ND_LINE_REGIMEN_CONCEPT_ID = 164514
ADULT_2ND_LINE_REGIMEN_CONCEPT_ID = 164513
ADULT_3RD_LINE_REGIMEN_CONCEPT_ID = 165702
CHILD_3RD_LINE_REGIMEN_CONCEPT_ID = 165703

NUMBER_OF_MISSED_DOSES_PER_MONTH = 165836

NEXT_APPOINTMENT_DATE_CONCEPT_ID = 5096

CERVICAL_CANCER_SCREENING_STATUS_CONCEPT_ID = 167139
CERVICAL_CANCER_TREATMENT_METHOD_CONCEPT_ID = 167150

ARV_DRUGS_ADHERENCE_CONCEPT_ID = 165290

def get_first_weight(doc,cutoff_datetime: Optional[datetime] = None):
    obs = get_first_obs(doc,CARE_CARD_FORM_ID, WEIGHT_KG_CONCEPT_ID)
    weight = obs.get("valueNumeric") if obs else None
    return weight

def get_functional_status_obs(doc, cutoff_datetime: Optional[datetime] = None):
    obs = obsutils.get_last_obs_before_date(doc, CARE_CARD_FORM_ID, FUNCTIONAL_STATUS_CONCEPT_ID, cutoff_datetime)
    return obs

def get_cervical_cancer_screening_status_obs(doc, cutoff_datetime: Optional[datetime] = None):
    obs = obsutils.get_last_obs_before_date(doc, CARE_CARD_FORM_ID, CERVICAL_CANCER_SCREENING_STATUS_CONCEPT_ID, cutoff_datetime)
    return obs

def get_cervical_cancer_treatment_provided_obs(doc,cervical_cancer_screening_status_encounter_id):
    obs = obsutils.get_obs_with_encounter_id(doc, CERVICAL_CANCER_TREATMENT_METHOD_CONCEPT_ID, cervical_cancer_screening_status_encounter_id)
    return obs


def get_last_who_stage_obs(doc,cutoff_datetime: Optional[datetime] = None):
    who_stage_obs = obsutils.get_last_obs_before_date(doc, CARE_CARD_FORM_ID, WHO_STAGE_CONCEPT_ID, cutoff_datetime)
    return who_stage_obs

def get_last_tb_diagnosed_obs(doc, cutoff_datetime: Optional[datetime] = None):
    tb_diagnosed_obs = obsutils.get_last_obs_with_valuecoded_before_date(doc, CARE_CARD_FORM_ID, TB_STATUS_CONCEPT_ID, [TB_DISEASE_DIAGNOSED_CONCEPT_ID], cutoff_datetime)
    return tb_diagnosed_obs

def get_last_nth_tb_status_obs_of_last_x_tb_statuses(doc, n, x, cutoff_datetime: Optional[datetime] = None):
    tb_status_obs = obsutils.get_nth_obs_of_last_x_obs(doc, CARE_CARD_FORM_ID, TB_STATUS_CONCEPT_ID, n, x, cutoff_datetime)
    return tb_status_obs

def get_nth_drug_adherence_obs_of_last_x_viral_loads(doc, n, x, cutoff_datetime: Optional[datetime] = None):
    viral_load_obs = obsutils.get_nth_obs_of_last_x_obs2(doc, CARE_CARD_FORM_ID, ARV_DRUGS_ADHERENCE_CONCEPT_ID, n, x, cutoff_datetime)
    return viral_load_obs

def get_first_who_stage_obs(doc,cutoff_datetime: Optional[datetime] = None):
    obs = get_first_obs(doc,CARE_CARD_FORM_ID, WHO_STAGE_CONCEPT_ID)
    return obs

def get_first_tb_status_obs(doc,cutoff_datetime: Optional[datetime] = None):
    obs = get_first_obs(doc,CARE_CARD_FORM_ID, TB_STATUS_CONCEPT_ID)
    return obs

def get_first_weight_obs(doc,cutoff_datetime: Optional[datetime] = None):
    weight_obs = get_first_obs(doc,CARE_CARD_FORM_ID, WEIGHT_KG_CONCEPT_ID)
    return weight_obs

def get_first_height_obs(doc,cutoff_datetime: Optional[datetime] = None):
    height_obs = get_first_obs(doc,CARE_CARD_FORM_ID, HEIGHT_CM_CONCEPT_ID)
    return height_obs

def get_current_pregnancy_status_obs(doc, cutoff_datetime: Optional[datetime] = None): 
    pregnancy_status_obs=obsutils.get_last_obs_before_date(doc,CARE_CARD_FORM_ID,PREGNANCY_STATUS_CONCEPT_ID,cutoff_datetime)
    return pregnancy_status_obs

def get_current_tb_status_obs(doc, cutoff_datetime: Optional[datetime] = None):
    tb_status_obs=obsutils.get_last_obs_before_date(doc,CARE_CARD_FORM_ID,TB_STATUS_CONCEPT_ID,cutoff_datetime)
    return tb_status_obs 

def get_current_weight_obs(doc, cutoff_datetime: Optional[datetime] = None):
    weight_obs=obsutils.get_last_obs_before_date(doc,CARE_CARD_FORM_ID,WEIGHT_KG_CONCEPT_ID,cutoff_datetime)
    return weight_obs

def get_current_height_obs(doc, cutoff_datetime: Optional[datetime] = None):
    height_obs=obsutils.get_last_obs_before_date(doc,CARE_CARD_FORM_ID,HEIGHT_CM_CONCEPT_ID,cutoff_datetime)
    return height_obs

def get_current_temperature_obs(doc, cutoff_datetime: Optional[datetime] = None):
    temperature_obs=obsutils.get_last_obs_before_date(doc,CARE_CARD_FORM_ID,TEMPERATURE_CONCEPT_ID,cutoff_datetime)
    return temperature_obs

def get_current_systolic_bp_obs(doc, cutoff_datetime: Optional[datetime] = None):
    systolic_obs=obsutils.get_last_obs_before_date(doc,CARE_CARD_FORM_ID,SYSTOLIC_BP_CONCEPT_ID,cutoff_datetime)
    return systolic_obs

def get_current_diastolic_bp_obs(doc, cutoff_datetime: Optional[datetime] = None):
    diastolic_obs=obsutils.get_last_obs_before_date(doc,CARE_CARD_FORM_ID,DIASTOLIC_BP_CONCEPT_ID,cutoff_datetime)
    return diastolic_obs

def get_current_bmi_obs(doc, cutoff_datetime: Optional[datetime] = None):
    bmi_obs=obsutils.get_last_obs_before_date(doc,CARE_CARD_FORM_ID,BMI_CONCEPT_ID,cutoff_datetime)
    return bmi_obs

def get_current_pregnancy_status(doc, cutoff_datetime: Optional[datetime] = None):
    obs = obsutils.get_last_obs_before_date(doc, CARE_CARD_FORM_ID, PREGNANCY_STATUS_CONCEPT_ID, cutoff_datetime)
    pregnancy_status = obs.get("variableValue") if obs else None
    return pregnancy_status

def get_current_pregnancy_status_datetime(doc, cutoff_datetime: Optional[datetime] = None):
    obs = obsutils.get_last_obs_before_date(doc, CARE_CARD_FORM_ID, PREGNANCY_STATUS_CONCEPT_ID, cutoff_datetime)
    pregnancy_status_datetime = obs.get("obsDatetime") if obs else None
    return pregnancy_status_datetime

def get_edd_for_last_pregnancy(doc, pregnancy_status_obs):
    if not pregnancy_status_obs:
        return None
    encounter_id = pregnancy_status_obs.get("encounterId")
    edd_obs = obsutils.get_obs_with_encounter_id(doc, EDD_CONCEPT_ID, encounter_id)
    return edd_obs

def get_clinical_next_appointment_date(doc, cutoff_datetime: Optional[datetime] = None):
    clinical_next_appointment_obs = obsutils.get_last_obs_before_date(doc, CARE_CARD_FORM_ID, NEXT_APPOINTMENT_DATE_CONCEPT_ID, cutoff_datetime)
    
    if not clinical_next_appointment_obs:
        return None
    next_appointment_date = clinical_next_appointment_obs.get("valueDatetime")
    return commonutils.validate_date(next_appointment_date) 

def get_last_delivery_edd_obs(doc, cutoff_datetime: Optional[datetime] = None):
    last_delivery_edd_obs = obsutils.get_last_obs_before_date(doc, CARE_CARD_FORM_ID, EDD_CONCEPT_ID, cutoff_datetime)
    return last_delivery_edd_obs

def get_lmp_for_last_pregnancy(doc, pregnancy_status_obs):
    if not pregnancy_status_obs:
        return None
    encounter_id = pregnancy_status_obs.get("encounterId")
    lmp_obs = obsutils.get_obs_with_encounter_id(doc, LMP_DATE_CONCEPT_ID, encounter_id)
    return lmp_obs

def get_gestation_weeks_for_last_pregnancy_obs(doc, pregnancy_status_obs):
    if not pregnancy_status_obs:
        return None
    encounter_id = pregnancy_status_obs.get("encounterId")
    gestation_weeks_obs = obsutils.get_obs_with_encounter_id(doc, GESTATION_WEEKS_CONCEPT_ID, encounter_id)
    return gestation_weeks_obs