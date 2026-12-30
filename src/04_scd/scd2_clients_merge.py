# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC CREATE WIDGET TEXT catalogo DEFAULT 'fintech_dev';

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG IDENTIFIER(:catalogo);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalogo).lab;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW clientes_tipadas_merge
# MAGIC COMMENT 'view de cliente tipada e estruturada (merge)'
# MAGIC AS SELECT
# MAGIC     id,
# MAGIC     name,
# MAGIC     ssn,
# MAGIC     email,
# MAGIC     CAST(current_age AS INT) AS current_age,
# MAGIC     CAST(retirement_age AS INT) AS retirement_age,
# MAGIC     MAKE_DATE(CAST(birth_year AS INT), CAST(birth_month AS INT), 1) AS data_nascimento,
# MAGIC     gender,
# MAGIC     address,
# MAGIC     CAST(latitude AS DOUBLE) AS latitude,
# MAGIC     CAST(longitude AS DOUBLE) AS longitude,
# MAGIC     CAST(REPLACE(per_capita_income, '$', '') AS DECIMAL(12, 2)) AS renda_per_capita,
# MAGIC     CAST(REPLACE(yearly_income, '$', '') AS DECIMAL(12, 2)) AS renda_anual,
# MAGIC     CAST(REPLACE(total_debt, '$', '') AS DECIMAL(12, 2)) AS divida_total,
# MAGIC     CAST(credit_score AS INT) AS credit_score,
# MAGIC     CAST(num_credit_cards AS INT) AS num_credit_cards,
# MAGIC     _rescued_data,
# MAGIC     _arquivo_origem,
# MAGIC     _ingerido_em
# MAGIC FROM bronze.raw_clientes
# MAGIC WHERE id IS NOT NULL

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*)
# MAGIC FROM clientes_tipadas_merge;
