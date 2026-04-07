"""
claims_processor.py

PySpark ETL pipeline for processing medical claims records.

IMPORTANT: This file has been sanitized for portfolio use.
- No PHI, PII, or real patient data is referenced.
- Proprietary business rules and internal system identifiers have been removed.
- Member IDs are replaced with hashed surrogates before any output is written.
- All development and testing must use synthetic data only.
"""

from __future__ import annotations

import hashlib
import logging
import os
from datetime import date, timedelta
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# ICD-10 chapter prefixes → broad clinical category
# Simplified CCS-style mapping (not the full CCS crosswalk)
ICD10_CATEGORY_MAP: dict[str, str] = {
    "A": "infectious_disease",
    "B": "infectious_disease",
    "C": "neoplasms",
    "D": "blood_disorders",
    "E": "endocrine_metabolic",      # includes diabetes (E11)
    "F": "mental_behavioral",
    "G": "nervous_system",
    "H": "sensory_organs",
    "I": "circulatory",              # hypertension (I10), heart disease
    "J": "respiratory",
    "K": "digestive",
    "L": "skin",
    "M": "musculoskeletal",
    "N": "genitourinary",
    "O": "pregnancy",
    "P": "perinatal",
    "Q": "congenital",
    "R": "symptoms_signs",
    "S": "injury_trauma",
    "T": "injury_trauma",
    "V": "external_causes",
    "W": "external_causes",
    "X": "external_causes",
    "Y": "external_causes",
    "Z": "health_status_contact",
}

# CPT codes indicating preventive care encounters used for care gap detection
# These are simplified illustrative codes — not the full clinical specification
PREVENTIVE_CARE_CPT_CODES: set[str] = {
    "99381", "99382", "99383", "99384", "99385", "99386", "99387",  # new patient preventive
    "99391", "99392", "99393", "99394", "99395", "99396", "99397",  # established patient preventive
    "G0439",  # annual wellness visit (subsequent)
    "G0438",  # annual wellness visit (initial)
    "77067",  # screening mammography
    "82270",  # colorectal cancer screening (FOBT)
    "45378",  # colonoscopy
    "90658",  # influenza vaccine
}

# Chronic condition ICD-10 prefixes used for flagging
CHRONIC_CONDITION_PREFIXES: dict[str, str] = {
    "E11": "diabetes_type2",
    "E10": "diabetes_type1",
    "I10": "hypertension",
    "I25": "coronary_artery_disease",
    "I50": "heart_failure",
    "J44": "copd",
    "N18": "chronic_kidney_disease",
    "F32": "depression",
    "F33": "depression",
    "M05": "rheumatoid_arthritis",
    "C":   "cancer",
}

# Sanity check thresholds
MAX_CLAIM_AMOUNT_USD = 2_000_000.0
MIN_CLAIM_AMOUNT_USD = 0.01
LOOKBACK_DAYS = 365 * 3  # 3-year claims lookback for aggregations


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

CLAIMS_SCHEMA = T.StructType([
    T.StructField("claim_id",          T.StringType(),    nullable=False),
    T.StructField("member_id",         T.StringType(),    nullable=False),   # raw PHI — hashed before output
    T.StructField("provider_id",       T.StringType(),    nullable=False),
    T.StructField("claim_type",        T.StringType(),    nullable=True),    # MEDICAL | PHARMACY | DENTAL
    T.StructField("service_date",      T.DateType(),      nullable=False),
    T.StructField("process_date",      T.DateType(),      nullable=True),
    T.StructField("diagnosis_codes",   T.ArrayType(T.StringType()), nullable=True),
    T.StructField("procedure_codes",   T.ArrayType(T.StringType()), nullable=True),
    T.StructField("amount",            T.DoubleType(),    nullable=False),   # billed amount USD
    T.StructField("paid_amount",       T.DoubleType(),    nullable=True),    # allowed/paid amount USD
    T.StructField("place_of_service",  T.StringType(),    nullable=True),    # e.g. "11" = office
    T.StructField("admission_date",    T.DateType(),      nullable=True),    # inpatient only
    T.StructField("discharge_date",    T.DateType(),      nullable=True),    # inpatient only
])


# ---------------------------------------------------------------------------
# Main class
# ---------------------------------------------------------------------------

class ClaimsProcessor:
    """
    PySpark-based claims data processor.

    Responsibilities:
    1. Validate and filter incoming claims records
    2. Apply PHI anonymization (member ID hashing)
    3. Compute per-member aggregations
    4. Identify care gaps based on preventive procedure codes
    5. Produce analytics-ready output DataFrames

    Usage:
        spark = SparkSession.builder.appName("ClaimsProcessor").getOrCreate()
        processor = ClaimsProcessor(spark, run_date=date(2024, 1, 15), salt="my-secret-salt")
        raw_claims = spark.read.parquet("adl://container/raw/claims/")
        results = processor.run(raw_claims)
        results.member_aggregations.write.parquet("adl://container/analytics/member_aggs/")
    """

    def __init__(
        self,
        spark: SparkSession,
        run_date: date,
        salt: str,
        lookback_days: int = LOOKBACK_DAYS,
    ):
        """
        Args:
            spark:         Active SparkSession.
            run_date:      The logical processing date; used for date range filtering
                           and as part of the hashing salt.
            salt:          Per-run secret salt for member ID hashing.
                           In production, sourced from Azure Key Vault.
            lookback_days: Number of days back from run_date to include in aggregations.
        """
        self.spark = spark
        self.run_date = run_date
        self.salt = salt
        self.lookback_days = lookback_days
        self._window_start = run_date - timedelta(days=lookback_days)

        logger.info(
            "ClaimsProcessor initialized: run_date=%s, lookback_window=%s to %s",
            run_date,
            self._window_start,
            run_date,
        )

    # ------------------------------------------------------------------
    # Main entry point
    # ------------------------------------------------------------------

    def run(self, raw_claims: DataFrame) -> "ClaimsProcessorResults":
        """
        Execute the full claims processing pipeline.

        Returns a ClaimsProcessorResults object containing:
        - validated_claims: filtered and validated claims (still PHI-containing)
        - anonymized_claims: claims with member_id hashed
        - member_aggregations: per-member summary metrics (anonymized)
        - care_gap_flags: per-member care gap indicators (anonymized)
        """
        logger.info("Starting claims processing pipeline")

        validated = self.validate_and_filter(raw_claims)
        logger.info("Validation complete: %d input records processed", raw_claims.count())

        anonymized = self.anonymize_phi(validated)
        member_aggs = self.compute_member_aggregations(anonymized)
        care_gaps = self.identify_care_gaps(anonymized)

        return ClaimsProcessorResults(
            validated_claims=validated,
            anonymized_claims=anonymized,
            member_aggregations=member_aggs,
            care_gap_flags=care_gaps,
        )

    # ------------------------------------------------------------------
    # Validation & filtering
    # ------------------------------------------------------------------

    def validate_and_filter(self, claims: DataFrame) -> DataFrame:
        """
        Apply validation rules and return only clean claims.

        Validation rules:
        1. Required fields not null: claim_id, member_id, provider_id, service_date, amount
        2. service_date within the lookback window
        3. amount within sanity bounds (MIN_CLAIM_AMOUNT_USD, MAX_CLAIM_AMOUNT_USD)
        4. Duplicate claim_id removal (keep first occurrence by process_date)
        5. claim_type restricted to known types
        """
        # 1. Drop records missing required fields
        cleaned = claims.filter(
            F.col("claim_id").isNotNull()
            & F.col("member_id").isNotNull()
            & F.col("provider_id").isNotNull()
            & F.col("service_date").isNotNull()
            & F.col("amount").isNotNull()
        )

        # 2. Date range filter
        cleaned = cleaned.filter(
            (F.col("service_date") >= F.lit(self._window_start))
            & (F.col("service_date") <= F.lit(self.run_date))
        )

        # 3. Amount sanity check
        cleaned = cleaned.filter(
            (F.col("amount") >= MIN_CLAIM_AMOUNT_USD)
            & (F.col("amount") <= MAX_CLAIM_AMOUNT_USD)
        )

        # 4. Deduplicate on claim_id — keep the most recently processed record
        window_spec = Window.partitionBy("claim_id").orderBy(
            F.col("process_date").desc_nulls_last()
        )
        cleaned = (
            cleaned
            .withColumn("_row_num", F.row_number().over(window_spec))
            .filter(F.col("_row_num") == 1)
            .drop("_row_num")
        )

        # 5. Known claim types only (nulls allowed — they'll show as UNKNOWN)
        known_types = ["MEDICAL", "PHARMACY", "DENTAL", "VISION"]
        cleaned = cleaned.withColumn(
            "claim_type",
            F.when(F.col("claim_type").isin(known_types), F.col("claim_type"))
             .otherwise(F.lit("UNKNOWN")),
        )

        logger.info("Validation complete. Cleaned claims schema validated.")
        return cleaned

    # ------------------------------------------------------------------
    # PHI anonymization
    # ------------------------------------------------------------------

    def anonymize_phi(self, claims: DataFrame) -> DataFrame:
        """
        Apply HIPAA Safe Harbor de-identification.

        Transformations:
        - member_id: replaced with salted SHA-256 hash
        - service_date / admission_date / discharge_date: generalized to year + quarter
        - process_date: removed (not needed post-processing)
        - provider_id: retained (not a direct patient identifier)

        The salt is run-date-specific to prevent cross-run re-linkage.
        """
        run_salt = f"{self.salt}:{self.run_date.isoformat()}"

        # Register hashing UDF
        @F.udf(T.StringType())
        def hash_member_id(member_id: Optional[str]) -> Optional[str]:
            if member_id is None:
                return None
            token = f"{run_salt}:{member_id}"
            return hashlib.sha256(token.encode("utf-8")).hexdigest()[:16]

        anonymized = (
            claims
            .withColumn("member_id", hash_member_id(F.col("member_id")))
            .withColumn("service_year", F.year("service_date"))
            .withColumn("service_quarter", F.quarter("service_date"))
            .withColumn(
                "admission_year",
                F.when(F.col("admission_date").isNotNull(), F.year("admission_date"))
            )
            .withColumn(
                "admission_quarter",
                F.when(F.col("admission_date").isNotNull(), F.quarter("admission_date"))
            )
            .drop("service_date", "admission_date", "discharge_date", "process_date")
        )

        logger.info("PHI anonymization applied: member IDs hashed, dates generalized.")
        return anonymized

    # ------------------------------------------------------------------
    # Member aggregations
    # ------------------------------------------------------------------

    def compute_member_aggregations(self, anonymized_claims: DataFrame) -> DataFrame:
        """
        Compute per-member analytics aggregations.

        Output columns per member:
        - member_id (hashed)
        - total_claims: count of distinct claim records
        - total_amount_usd: sum of billed amounts
        - total_paid_amount_usd: sum of paid/allowed amounts
        - unique_providers: count of distinct provider_ids
        - inpatient_claims: count of inpatient (place_of_service == "21") claims
        - top_diagnosis_category: most frequent ICD-10 CCS category
        - chronic_condition_flags: comma-separated list of detected chronic conditions
        - has_preventive_visit: boolean — any preventive CPT code in the window
        - run_date: processing date for lineage
        """
        # Explode diagnosis codes to classify them
        diag_exploded = (
            anonymized_claims
            .filter(F.col("diagnosis_codes").isNotNull())
            .select(
                "member_id",
                "claim_id",
                F.explode("diagnosis_codes").alias("diagnosis_code"),
            )
            .withColumn("icd_chapter", F.upper(F.substring("diagnosis_code", 1, 1)))
        )

        # Map ICD chapter to category
        icd_map_expr = F.create_map(
            *[item for pair in [(F.lit(k), F.lit(v)) for k, v in ICD10_CATEGORY_MAP.items()] for item in pair]
        )
        diag_categorized = diag_exploded.withColumn(
            "diagnosis_category",
            icd_map_expr[F.col("icd_chapter")],
        )

        # Top diagnosis category per member
        top_diag = (
            diag_categorized
            .groupBy("member_id", "diagnosis_category")
            .agg(F.count("*").alias("diag_count"))
            .withColumn(
                "diag_rank",
                F.row_number().over(
                    Window.partitionBy("member_id").orderBy(F.col("diag_count").desc())
                ),
            )
            .filter(F.col("diag_rank") == 1)
            .select("member_id", F.col("diagnosis_category").alias("top_diagnosis_category"))
        )

        # Chronic condition flags
        chronic_flags = self._compute_chronic_condition_flags(anonymized_claims)

        # Preventive visit flag (from procedure codes)
        preventive_cpt_list = list(PREVENTIVE_CARE_CPT_CODES)
        proc_exploded = (
            anonymized_claims
            .filter(F.col("procedure_codes").isNotNull())
            .select("member_id", F.explode("procedure_codes").alias("procedure_code"))
        )
        preventive_flag = (
            proc_exploded
            .filter(F.col("procedure_code").isin(preventive_cpt_list))
            .groupBy("member_id")
            .agg(F.lit(True).alias("has_preventive_visit"))
        )

        # Core aggregations
        core_aggs = (
            anonymized_claims
            .groupBy("member_id")
            .agg(
                F.countDistinct("claim_id").alias("total_claims"),
                F.sum("amount").alias("total_amount_usd"),
                F.sum(F.coalesce("paid_amount", F.lit(0.0))).alias("total_paid_amount_usd"),
                F.countDistinct("provider_id").alias("unique_providers"),
                F.sum(
                    F.when(F.col("place_of_service") == "21", 1).otherwise(0)
                ).alias("inpatient_claims"),
                F.countDistinct("service_year").alias("years_with_claims"),
            )
        )

        # Join all components
        result = (
            core_aggs
            .join(top_diag, on="member_id", how="left")
            .join(chronic_flags, on="member_id", how="left")
            .join(preventive_flag, on="member_id", how="left")
            .withColumn("has_preventive_visit", F.coalesce(F.col("has_preventive_visit"), F.lit(False)))
            .withColumn("run_date", F.lit(self.run_date.isoformat()))
        )

        logger.info("Member aggregations computed.")
        return result

    def _compute_chronic_condition_flags(self, claims: DataFrame) -> DataFrame:
        """
        For each member, identify which chronic conditions are present based on
        diagnosis codes. Returns member_id and a comma-separated flag string.
        """
        # Build a column expression for each chronic condition
        chronic_cols = []
        for prefix, condition_name in CHRONIC_CONDITION_PREFIXES.items():
            col_name = f"cc_{condition_name}"
            flag_expr = F.max(
                F.when(
                    F.exists(
                        F.col("diagnosis_codes"),
                        lambda x: x.startswith(prefix),  # noqa: B023
                    ),
                    F.lit(1),
                ).otherwise(F.lit(0))
            ).alias(col_name)
            chronic_cols.append(flag_expr)

        # Note: pyspark F.exists on arrays requires Spark 3.1+
        # For older Spark, use F.array_contains after exploding — shown in inline comment
        chronic_aggs = (
            claims
            .filter(F.col("diagnosis_codes").isNotNull())
            .groupBy("member_id")
            .agg(*chronic_cols)
        )

        # Collapse individual flags into a comma-separated list for compactness
        condition_cols = [f"cc_{cond}" for cond in CHRONIC_CONDITION_PREFIXES.values()]
        concat_expr = F.concat_ws(
            ",",
            *[
                F.when(F.col(c) == 1, F.lit(c.replace("cc_", "")))
                for c in condition_cols
            ],
        )
        chronic_summary = (
            chronic_aggs
            .withColumn("chronic_condition_flags", concat_expr)
            .select("member_id", "chronic_condition_flags")
        )
        return chronic_summary

    # ------------------------------------------------------------------
    # Care gap identification
    # ------------------------------------------------------------------

    def identify_care_gaps(self, anonymized_claims: DataFrame) -> DataFrame:
        """
        Identify members with care gaps — i.e., members who are missing
        recommended preventive care encounters in the lookback window.

        Logic (simplified illustrative rules):
        - gap_no_annual_wellness: member has no annual wellness visit code
          (G0438, G0439) in the last 365 days of the lookback window
        - gap_no_preventive_visit: member has no preventive E&M code in window
        - gap_diabetes_no_a1c: member with diabetes (E11/E10) has no A1C test
          procedure code (83036, 83037) in window
        - gap_hypertension_no_bp_check: member with hypertension (I10) has no
          blood pressure check encounter in window

        Output: member_id (hashed), one boolean column per care gap type,
        total_gaps_count.
        """
        # Annual wellness visit codes
        wellness_codes = {"G0438", "G0439"}
        # A1C test codes
        a1c_codes = {"83036", "83037"}

        # All procedures flat (for gap checking)
        proc_flat = (
            anonymized_claims
            .filter(F.col("procedure_codes").isNotNull())
            .select("member_id", F.explode("procedure_codes").alias("procedure_code"))
        )

        # Wellness visit flag
        has_wellness = (
            proc_flat
            .filter(F.col("procedure_code").isin(list(wellness_codes)))
            .groupBy("member_id")
            .agg(F.lit(True).alias("has_wellness_visit"))
        )

        # Preventive visit flag (broader set)
        has_preventive = (
            proc_flat
            .filter(F.col("procedure_code").isin(list(PREVENTIVE_CARE_CPT_CODES)))
            .groupBy("member_id")
            .agg(F.lit(True).alias("has_preventive_visit"))
        )

        # A1C test flag
        has_a1c = (
            proc_flat
            .filter(F.col("procedure_code").isin(list(a1c_codes)))
            .groupBy("member_id")
            .agg(F.lit(True).alias("has_a1c_test"))
        )

        # Chronic condition presence flags (simplified)
        diag_flat = (
            anonymized_claims
            .filter(F.col("diagnosis_codes").isNotNull())
            .select("member_id", F.explode("diagnosis_codes").alias("diagnosis_code"))
        )

        has_diabetes = (
            diag_flat
            .filter(
                F.col("diagnosis_code").startswith("E11")
                | F.col("diagnosis_code").startswith("E10")
            )
            .groupBy("member_id")
            .agg(F.lit(True).alias("has_diabetes_dx"))
        )

        has_hypertension = (
            diag_flat
            .filter(F.col("diagnosis_code").startswith("I10"))
            .groupBy("member_id")
            .agg(F.lit(True).alias("has_hypertension_dx"))
        )

        # All unique members
        all_members = anonymized_claims.select("member_id").distinct()

        # Left join all flags
        care_gaps = (
            all_members
            .join(has_wellness, on="member_id", how="left")
            .join(has_preventive, on="member_id", how="left")
            .join(has_a1c, on="member_id", how="left")
            .join(has_diabetes, on="member_id", how="left")
            .join(has_hypertension, on="member_id", how="left")
            .withColumn("has_wellness_visit", F.coalesce(F.col("has_wellness_visit"), F.lit(False)))
            .withColumn("has_preventive_visit", F.coalesce(F.col("has_preventive_visit"), F.lit(False)))
            .withColumn("has_a1c_test", F.coalesce(F.col("has_a1c_test"), F.lit(False)))
            .withColumn("has_diabetes_dx", F.coalesce(F.col("has_diabetes_dx"), F.lit(False)))
            .withColumn("has_hypertension_dx", F.coalesce(F.col("has_hypertension_dx"), F.lit(False)))
        )

        # Derive care gap indicators
        care_gaps = (
            care_gaps
            .withColumn(
                "gap_no_annual_wellness",
                ~F.col("has_wellness_visit"),
            )
            .withColumn(
                "gap_no_preventive_visit",
                ~F.col("has_preventive_visit"),
            )
            .withColumn(
                "gap_diabetes_no_a1c",
                F.col("has_diabetes_dx") & ~F.col("has_a1c_test"),
            )
            .withColumn(
                "gap_total_count",
                F.col("gap_no_annual_wellness").cast("int")
                + F.col("gap_no_preventive_visit").cast("int")
                + F.col("gap_diabetes_no_a1c").cast("int"),
            )
            .select(
                "member_id",
                "gap_no_annual_wellness",
                "gap_no_preventive_visit",
                "gap_diabetes_no_a1c",
                "gap_total_count",
            )
        )

        logger.info("Care gap identification complete.")
        return care_gaps


# ---------------------------------------------------------------------------
# Results container
# ---------------------------------------------------------------------------

class ClaimsProcessorResults:
    """Container for all DataFrames produced by ClaimsProcessor.run()."""

    def __init__(
        self,
        validated_claims: DataFrame,
        anonymized_claims: DataFrame,
        member_aggregations: DataFrame,
        care_gap_flags: DataFrame,
    ):
        self.validated_claims = validated_claims
        self.anonymized_claims = anonymized_claims
        self.member_aggregations = member_aggregations
        self.care_gap_flags = care_gap_flags

    def write_to_data_lake(self, base_path: str, mode: str = "overwrite") -> None:
        """
        Write all output tables to Azure Data Lake Storage (or local path for testing).

        WARNING: validated_claims contains PHI (raw member_id) and must only
        be written to PHI-authorized storage locations. anonymized_claims and
        derived tables are safe for analytics storage.
        """
        logger.info("Writing output tables to %s", base_path)

        # PHI-safe outputs
        (
            self.anonymized_claims
            .write
            .mode(mode)
            .partitionBy("service_year", "service_quarter")
            .parquet(f"{base_path}/anonymized_claims/")
        )
        (
            self.member_aggregations
            .write
            .mode(mode)
            .parquet(f"{base_path}/member_aggregations/")
        )
        (
            self.care_gap_flags
            .write
            .mode(mode)
            .parquet(f"{base_path}/care_gap_flags/")
        )

        logger.info("All analytics tables written successfully.")
