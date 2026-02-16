
CREATE OR REPLACE TABLE dev.feedback_loop.gold_fbl_codeset_detail
PARTITIONED BY (health_system_code, service_line)
AS
SELECT
     automation_category,
     case_status,
    _input_file_date,
    procedure_list_fbl,
    diagnosis_list_fbl,
    
    COUNT(*) AS total_count,
    
    SUM(CASE WHEN COALESCE(flag_fbl_scit_procedures_match, false) = true 
              AND COALESCE(primary_diagnosis_match_fbl_scit, false) = true 
              AND COALESCE(flag_fbl_scit_diagnoses_match, false) = true 
         THEN 1 ELSE 0 END) AS cpt_match_picd_match_icds_match_count,
    
    SUM(CASE WHEN COALESCE(flag_fbl_scit_procedures_match, false) = true 
              AND COALESCE(primary_diagnosis_match_fbl_scit, false) = false 
              AND COALESCE(flag_fbl_scit_diagnoses_match, false) = true 
         THEN 1 ELSE 0 END) AS cpt_match_picd_miss_icds_match_count,
    
    SUM(CASE WHEN COALESCE(flag_fbl_scit_procedures_match, false) = true 
              AND COALESCE(primary_diagnosis_match_fbl_scit, false) = true 
              AND COALESCE(flag_fbl_scit_diagnoses_match, false) = false 
         THEN 1 ELSE 0 END) AS cpt_match_picd_match_icds_miss_count,
    
    SUM(CASE WHEN COALESCE(flag_fbl_scit_procedures_match, false) = true 
              AND COALESCE(primary_diagnosis_match_fbl_scit, false) = false 
              AND COALESCE(flag_fbl_scit_diagnoses_match, false) = false 
         THEN 1 ELSE 0 END) AS cpt_match_picd_miss_icds_miss_count,
    
    SUM(CASE WHEN COALESCE(flag_fbl_scit_procedures_match, false) = false 
              AND COALESCE(primary_diagnosis_match_fbl_scit, false) = true 
              AND COALESCE(flag_fbl_scit_diagnoses_match, false) = true 
         THEN 1 ELSE 0 END) AS cpt_miss_picd_match_icds_match_count,
    
    SUM(CASE WHEN COALESCE(flag_fbl_scit_procedures_match, false) = false 
              AND COALESCE(primary_diagnosis_match_fbl_scit, false) = false 
              AND COALESCE(flag_fbl_scit_diagnoses_match, false) = true 
         THEN 1 ELSE 0 END) AS cpt_miss_picd_miss_icds_match_count,
    
    SUM(CASE WHEN COALESCE(flag_fbl_scit_procedures_match, false) = false 
              AND COALESCE(primary_diagnosis_match_fbl_scit, false) = true 
              AND COALESCE(flag_fbl_scit_diagnoses_match, false) = false 
         THEN 1 ELSE 0 END) AS cpt_miss_picd_match_icds_miss_count,
    
    SUM(CASE WHEN COALESCE(flag_fbl_scit_procedures_match, false) = false 
              AND COALESCE(primary_diagnosis_match_fbl_scit, false) = false 
              AND COALESCE(flag_fbl_scit_diagnoses_match, false) = false 
         THEN 1 ELSE 0 END) AS cpt_miss_picd_miss_icds_miss_count,
    
    health_system_code,
    service_line

FROM dev.feedback_loop.silver_fbl_recon_case_summary
WHERE fbl_match_status = 'MATCH'
GROUP BY 
    health_system_code, 
    service_line, 
    case_status,
    automation_category,
    _input_file_date, 
    procedure_list_fbl,
    diagnosis_list_fbl;