# Databricks notebook source
# Shared setup for the project notebooks. The context path points to this
# notebook inside the checked-out Databricks Git folder.
import os
import sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
repo_root = os.path.dirname(os.path.dirname(notebook_path))
source_root = os.path.join(repo_root, "src")
if source_root not in sys.path:
    sys.path.insert(0, source_root)

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "airwatch")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
