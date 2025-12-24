# Databricks notebook source
# MAGIC %sql
# MAGIC create catalog if not exists pei_group;
# MAGIC create schema if not exists pei_group.bronze;
# MAGIC create volume pei_group.bronze.landing;