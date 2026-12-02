import shutil
import tempfile
from html import escape

import dataiku
import pandas as pd
from dataiku.runnables import Runnable

from sas_schema import get_sas_metadata_schema, infer_numeric_types


class InferSasSchema(Runnable):
    def __init__(self, project_key, config, plugin_config):
        self.project_key = project_key
        self.config = config

    def run(self, progress_callback):
        dataset_name = self.config["dataset"]
        project = dataiku.api_client().get_project(self.project_key)
        dataset = project.get_dataset(dataset_name)
        settings = dataset.get_settings()
        raw = settings.get_raw()
        format_params = raw.get("formatParams", {})
        config = format_params.get("config", {})
        folder_id = raw.get("params", {}).get("folderSmartId")
        if raw.get("type") != "FilesInFolder" or not folder_id:
            raise ValueError("Select a dataset backed by a managed folder.")
        if raw.get("formatType") != "format_sas-format_sas" or config.get("sas_format", "sas7bdat").lower() != "sas7bdat":
            raise ValueError("Select a dataset using the SAS7BDAT format with SAS using Pandas.")
        if format_params.get("compress") not in (None, "", "NONE"):
            raise ValueError("Select a dataset without an outer file compression setting.")

        files = dataiku.Dataset(dataset_name, project_key=self.project_key).get_files_info()["globalPaths"]
        if len(files) != 1 or not files[0]["path"].lower().endswith(".sas7bdat"):
            raise ValueError("The dataset must select exactly one .sas7bdat file.")
        path = files[0]["path"]
        folder = dataiku.Folder(folder_id, project_key=self.project_key)
        encoding = config.get("encoding", "latin_1")
        chunksize = int(config.get("chunksize", 10000))
        with tempfile.TemporaryFile(mode="w+b") as source:
            with folder.get_download_stream(path) as stream:
                shutil.copyfileobj(stream, source, length=500_000)
            source.seek(0)
            with pd.read_sas(source, format="sas7bdat", encoding=encoding, chunksize=chunksize) as reader:
                schema, _ = get_sas_metadata_schema(reader, "sas7bdat", encoding)
                numeric_types, row_count = infer_numeric_types(reader, schema)

        if not schema:
            raise ValueError("The SAS file does not describe any columns.")
        columns = [
            {"name": column["name"], "type": (numeric_types.get(column["name"]) or column["type"]).lower()}
            for column in schema
        ]
        applied = self.config.get("apply_schema", False)
        if applied:
            # Refresh settings after the scan so unrelated edits are preserved.
            settings = dataset.get_settings()
            current = settings.get_raw()
            if any(current.get(key) != raw.get(key) for key in ("type", "params", "formatType", "formatParams", "schema")):
                raise ValueError("Dataset source, format or schema changed during the scan. Run the macro again.")
            if dataiku.Dataset(dataset_name, project_key=self.project_key).get_files_info()["globalPaths"] != files:
                raise ValueError("Dataset files changed during the scan. Run the macro again.")
            stored_schema = current.setdefault("schema", {})
            previous = {column["name"]: column for column in stored_schema.get("columns", [])}
            stored_schema["columns"] = [{**previous.get(column["name"], {}), **column} for column in columns]
            stored_schema["userModified"] = True
            read_options = current["formatParams"].setdefault("config", {})
            read_options.update(detect_integers=False, use_original_schema=True)
            settings.save()

        rows = "".join(
            "<tr><td>{}</td><td>{}</td></tr>".format(escape(column["name"]), escape(column["type"]))
            for column in columns
        )
        status = "Schema applied." if applied else "Proposed schema. Run again with Apply the schema to save it."
        return (
            f"<p>{status} Scanned {row_count:,} rows in {escape(path)}.</p>"
            f"<table><tr><th>Column</th><th>SAS type inferred for DSS</th></tr>{rows}</table>"
        )
