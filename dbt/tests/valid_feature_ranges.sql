select dataset,case_id from {{ ref('mart_application_features') }}
where previous_application_count<0 or bureau_contract_count<0 or person_count<0
 or previous_applications_in_window>previous_application_count
 or bureau_active_contract_count>bureau_contract_count
 or bureau_contracts_in_window>bureau_contract_count
 or bureau_overdue_contract_count>bureau_contract_count
 or days_since_previous_application<0 or days_since_latest_bureau_credit<0
 or employment_tenure_days<0 or applicant_age_years not between {{ var('age_min') }} and {{ var('age_max') }}
 or credit_amount<0 or annuity<0 or applicant_income<0
