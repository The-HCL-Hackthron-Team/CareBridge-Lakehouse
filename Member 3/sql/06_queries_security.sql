
-- CAREBRIDGE LAKEHOUSE
-- MEMBER 3: GOLD ANALYTICS AND HISTORICAL QUERIES

USE SCHEMA workspace.carebridge;

-- Q1: Daily appointments by clinic, city and channel
SELECT *
FROM gold_daily_appointments
ORDER BY day DESC, clinic_id
LIMIT 100;


-- Q2: Appointment completion, cancellation and no-show rates
SELECT *
FROM gold_appointment_rates
ORDER BY clinic_id;


-- Q3: Monthly revenue
SELECT
    month,
    clinic_id,
    gross,
    discount,
    net
FROM gold_monthly_revenue
ORDER BY month, clinic_id;


-- Q4: Billing and payment reconciliation
SELECT
    pay_state,
    COUNT(*) AS bills,
    SUM(net_amount) AS billed,
    SUM(paid) AS paid
FROM gold_bill_reconciliation
GROUP BY pay_state
ORDER BY pay_state;


-- Q5: Patient visit frequency
SELECT *
FROM gold_visit_frequency
ORDER BY visit_count DESC
LIMIT 20;


-- Q6: Clinic operational scorecard
SELECT *
FROM gold_clinic_scorecard
ORDER BY net_revenue DESC;


-- Q7: Historical patient dimension lookup
SELECT *
FROM dim_patient_scd2
WHERE patient_id = 'P00001'
  AND effective_from <= TIMESTAMP '2026-06-04 23:59:59'
  AND (
      effective_to > TIMESTAMP '2026-06-04 23:59:59'
      OR effective_to IS NULL
  );
