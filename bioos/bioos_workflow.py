import argparse
import json
import logging
import os
import re
import sys
import time
from typing import Any, Dict
from urllib.parse import urlsplit

import pandas as pd

from bioos import bioos
from bioos.config import Config, DEFAULT_ENDPOINT
from bioos.errors import NotFoundError, ParameterError
from bioos.ops.auth import login_to_bioos
from bioos.ops.workspace_files import _upload_local_files_with_workspace
from bioos.resource.workflows import Run


def uniquify_columns(cols: list[str]) -> list[str]:
    seen, out = {}, []
    for col in cols:
        base = col.split(".")[-1]
        if base not in seen:
            seen[base] = 0
            out.append(base)
        else:
            seen[base] += 1
            out.append(f"{base}_{seen[base]}")  # fastq → fastq_1 → fastq_2
    return out


def recognize_files_from_input_json(workflow_input_json: dict) -> dict:
    putative_files = {}

    # this version only support absolute path

    for key, value in workflow_input_json.items():
        if str(value).startswith("s3"):
            continue

        if "registry-vpc" in str(value):
            continue

        if "/" in str(value):
            putative_files[key] = value

    return putative_files


def collect_local_file_paths(value: Any) -> set[str]:
    paths = set()

    if isinstance(value, dict):
        for nested_value in value.values():
            paths.update(collect_local_file_paths(nested_value))
        return paths

    if isinstance(value, list):
        for nested_value in value:
            paths.update(collect_local_file_paths(nested_value))
        return paths

    if not isinstance(value, str):
        return paths

    if value.startswith("s3"):
        return paths

    if "registry-vpc" in value:
        return paths

    if os.path.isfile(value):
        paths.add(value)

    return paths


def replace_local_paths_with_s3(value: Any, source_to_s3: dict[str, str]) -> Any:
    if isinstance(value, dict):
        return {
            key: replace_local_paths_with_s3(nested_value, source_to_s3)
            for key, nested_value in value.items()
        }

    if isinstance(value, list):
        return [
            replace_local_paths_with_s3(nested_value, source_to_s3)
            for nested_value in value
        ]

    if isinstance(value, str):
        return source_to_s3.get(value, value)

    return value


def dataframe_map_compat(df: pd.DataFrame, func):
    # version in setup.py to 2.1+, where DataFrame.map is available.
    if hasattr(df, "map"):
        return df.map(func)
    return df.applymap(func)

def get_logger():
    global LOGGER

    LOGGER = logging.getLogger(__name__)
    LOGGER.setLevel(logging.DEBUG)
    formatter = logging.Formatter("%(asctime)s %(levelname)s: %(message)s")

    handler = logging.StreamHandler()
    handler.setLevel(logging.DEBUG)
    handler.setFormatter(formatter)
    LOGGER.addHandler(handler)

    return LOGGER


# 引入langchain，利用dash起一个界面？
# 将启明的内容整合进来
# 与Workspace SPEC做映射
class Bioos_workflow:

    def __init__(self, workspace_name: str, workflow_name: str) -> None:
        # global LOGGER
        self.logger = get_logger()
        self.workspace_name = workspace_name

        # get workspace id
        df = bioos.list_workspaces()
        ser = df[df.Name == workspace_name].ID
        if len(ser) != 1:
            raise NotFoundError("Workspace", workspace_name)
        workspace_id = ser.to_list()[0]
        self.workspace_id = workspace_id

        self.ws = bioos.workspace(workspace_id)
        self.wf = self.ws.workflow(name=workflow_name)

    # 需要有推定上传目的地址的机制，由WES endpoint的配置来指定
    def input_provision(self, workflow_input_json: dict, force: bool = False):
        # need to support different source and target
        # 输入的是WDL的标准json，有两种形式，单例的{}和多例的[{}]，为简单表述，这里以单例形式处理

        # find files
        putative_files = recognize_files_from_input_json(workflow_input_json)

        # upload files
        update_dict = {}
        df = self.ws.files.list('input_provision')
        uploaded_files = [] if df.empty else df.key.to_list()

        # 这里可以改为数组上传
        for key, value in putative_files.items():
            target = f"input_provision/{os.path.basename(value)}"

            # skip existed file upload
            if not force and target in uploaded_files:
                self.logger.info(f"Skip tos existed file {value}")
            else:
                # 这里的target是prefix
                self.logger.info(f"Start upload {value}.")
                self.ws.files.upload(value,
                                     target="input_provision/",
                                     flatten=True)
                self.logger.info(f"Finish upload {value}.")

            s3_location = self.ws.files.s3_urls(target)[0]
            update_dict[key] = s3_location

        # update json
        workflow_input_json.update(update_dict)
        return workflow_input_json

    def output_provision(self):
        pass

    def preprocess(self,
                   input_json_file: str,
                   data_model_name: str = "dm",
                   submission_desc: str = "Submit by pybioos",
                   call_caching: bool = True,
                   force_reupload: bool = False):
        with open(input_json_file, encoding="utf-8") as handle:
            input_json = json.load(handle)
        self.logger.info("Load json input successfully.")

        # 将单例的模式转换成向量形式
        if isinstance(input_json, list):
            inputs_list = input_json
        else:
            inputs_list = [
                input_json,
            ]

        # 处理provision，更新inputs_list
        inputs_list_update = []
        for input_dict in inputs_list:
            # 处理null值
            input_dict = handle_null_values(input_dict)
            input_dict_update = self.input_provision(input_dict,
                                                     force_reupload)
            inputs_list_update.append(input_dict_update)

        # 生成datamodel并上传
        # 这里还需要处理id列的内容
        df = pd.DataFrame(inputs_list_update)
        id_col = f"{data_model_name}_id"
        columns = [
            id_col,
        ]
        columns.extend(df.columns)
        df[id_col] = [f"tmp_{x}" for x in list(range(len(df)))]
        df = df.reindex(columns=columns)
        columns = [key.split(".")[-1] for key in df.columns.to_list()]
        df.columns = pd.Index(columns)

        # 这里可能要对每次新上传的datamodel进行重命名
        # 这里经证实只支持全str类型的df
        self.ws.data_models.write(
            {data_model_name: dataframe_map_compat(df, str)},
            force=True,
        )
        self.logger.info("Set data model successfully.")

        # 生成veapi需要的输入结构
        unupdate_dict = inputs_list[0]
        for key, value in unupdate_dict.items():
            unupdate_dict[key] = f'this.{key.split(".")[-1]}'

        self.params_submit = {
            "inputs": json.dumps(unupdate_dict),
            "outputs": "{}",
            "data_model_name": data_model_name,
            "row_ids": df[id_col].to_list(),
            "submission_desc": submission_desc,
            "call_caching": call_caching,
        }
        self.logger.info("Build submission params successfully.")

        return self.params_submit

    def preprocess2(self,
                    input_json_file: str,
                    data_model_name: str = "dm",
                    submission_desc: str = "Submit by pybioos",
                    call_caching: bool = True,
                    force_reupload: bool = False,
                    mount_tos: bool = False):
        if not os.path.isfile(input_json_file):
            raise ParameterError('Input_json_file is not found.')
        #给每一个data_model加一个uuid，保证不重复
        if data_model_name == "dm":
            data_model_name = f"dm_{int(time.time())}"

        with open(input_json_file, encoding="utf-8") as handle:
            input_json = json.load(handle)
        self.logger.info("Load json input successfully.")

        putative_files = collect_local_file_paths(input_json)
        file_str = ''
        for putative_file in putative_files:
            file_str = file_str + '\t' + putative_file + '\n'

        self.logger.info(
            f"Putative files need to upload includes:\n{file_str}")

        # provision upload and file path replace
        source_to_s3 = {}
        if putative_files:
            upload_result = _upload_local_files_with_workspace(
                ws=self.ws,
                workspace_id=self.workspace_id,
                workspace_name=self.workspace_name,
                sources=sorted(putative_files),
                target="input_provision/",
                flatten=True,
                skip_existing=not force_reupload,
            )
            for uploaded_file in upload_result["uploaded_files"]:
                self.logger.info(f"Finish upload {uploaded_file['source']}.")
            for skipped_file in upload_result["skipped_files"]:
                self.logger.info(
                    f"Skip target site already existed file {skipped_file['source']}.")
            source_to_s3 = {
                item["source"]: item["s3_url"]
                for item in upload_result["uploaded_files"] + upload_result["skipped_files"]
            }
        input_json = replace_local_paths_with_s3(input_json, source_to_s3)

        # start build params_submit
        self.params_submit = {
            "outputs": "{}",
            "submission_desc": submission_desc,
            "call_caching": call_caching,
            "mount_tos": mount_tos,
        }

        # if the input json is a batch or singleton submission
        if isinstance(input_json, list):  # batch mode
            self.logger.info("Batch mode found.")

            # handle NULL
            cleaned_input_json = [{
                key: value
                for key, value in json_dict.items() if value is not None
            } for json_dict in input_json]

            # build data model for batch mode
            inputs_list = cleaned_input_json
            df = pd.DataFrame(inputs_list)
            id_col = f"{data_model_name}_id"
            columns = [
                id_col,
            ]
            columns.extend(df.columns)
            df[id_col] = [f"tmp_{x}" for x in list(range(len(df)))]
            df = df.reindex(columns=columns)
            columns = [key.split(".")[-1] for key in df.columns.to_list()]
            #df.columns = pd.Index(columns)
            df.columns = pd.Index(uniquify_columns(df.columns.to_list()))

            # write data models
            self.ws.data_models.write({data_model_name: dataframe_map_compat(df, str)},
                                      force=True)
            self.logger.info("Set data model successfully.")

            # match the batch sytax of Bio-OS
            unupdate_dict = inputs_list[0]
            for key, _ in unupdate_dict.items():
                unupdate_dict[key] = f'this.{key.split(".")[-1]}'

            self.params_submit["inputs"] = json.dumps(unupdate_dict)
            self.params_submit["data_model_name"] = data_model_name
            self.params_submit["row_ids"] = df[id_col].to_list()

        else:  # singleton mode
            self.logger.info("Singleton mode found.")

            cleaned_input_json = {
                key: value
                for key, value in input_json.items() if value is not None
            }
            self.params_submit["inputs"] = json.dumps(cleaned_input_json)

        self.logger.info("Build params dict successfully.")
        return self.params_submit

    def postprocess(self, download=False, download_dir="."):
        file_resource = self.ws.files
        response = Config.service().list_submissions({
            "WorkspaceID": self.workspace_id,
            "Filter": {"IDs": [self.submission_id]},
        })
        submission = next(
            (item for item in (response.get("Items") or []) if item.get("ID") == self.submission_id),
            {},
        )
        execution_dir = submission.get("FinalExecutionDir")
        if execution_dir:
            directory = urlsplit(execution_dir)
            if (directory.scheme or directory.netloc) and (
                directory.scheme != "s3" or directory.netloc != file_resource.bucket
            ):
                raise RuntimeError("FinalExecutionDir must reference the workspace's S3 bucket.")
            prefix = directory.path.strip("/")
            if not prefix:
                raise RuntimeError("FinalExecutionDir does not identify a submission directory.")
            listing = file_resource.list(prefix=f"{prefix}/", recursive=True)
            files = [key for key in listing.get("key", []) if not key.endswith("/")]
        else:
            listing = file_resource.list(recursive=True)
            files = [
                key for key in listing.get("key", [])
                if not key.endswith("/") and self.submission_id in key.split("/")[:-1]
            ]

        if not files:
            self.logger.info("No files found for submission %s.", self.submission_id)
            return

        for file in files:
            self.logger.info("%s", file)

        if download:
            os.makedirs(download_dir, exist_ok=True)
            if not file_resource.download(files, download_dir, flatten=False):
                raise RuntimeError(f"Could not download all submission files to {download_dir}.")
            self.logger.info("Download finish.")

    def submit_workflow_bioosapi(self):
        """Submit workflow using Bio-OS API"""
        self.submission_id = self.wf.create_submission(**self.params_submit)
        self.runs = []
        self.logger.info("Workflow submitted. Submission ID: %s", self.submission_id)
        try:
            self.monitor_workflow()
        except Exception as exc:
            self.logger.warning("Could not list runs for submission %s: %s", self.submission_id, exc)
        return self.runs

    def monitor_workflow(self):
        result = Run.list_runs(
            workspace_id=self.workspace_id,
            submission_id=self.submission_id,
            page_size=0,
        )
        runs = [
            Run(self.workspace_id, item["ID"], self.submission_id)
            for item in (result.get("Items") or [])
        ]
        for run in runs:
            run.sync()
        self.runs = runs
        return self.runs

    def wait_for_runs(self, interval):
        row_ids = self.params_submit.get("row_ids") if self.params_submit.get("data_model_name") else None
        expected_runs = len(set(row_ids)) if row_ids else 1
        while True:
            if len(self.runs) >= expected_runs and all(
                run.status in ("Succeeded", "Failed") for run in self.runs
            ):
                return
            if len(self.runs) < expected_runs:
                result = Config.service().list_submissions({
                    "WorkspaceID": self.workspace_id,
                    "Filter": {"IDs": [self.submission_id]},
                })
                items = result.get("Items") or []
                if len(items) == 1 and items[0].get("Status") in ("Succeeded", "Failed"):
                    self.monitor_workflow()
                    if len(self.runs) < expected_runs:
                        if not row_ids:
                            return
                        raise RuntimeError(
                            f"Submission reached {items[0]['Status']}, but only "
                            f"{len(self.runs)} of {expected_runs} expected runs are visible."
                        )
                    continue
            self.logger.info("Monitoring submission %s.", self.submission_id)
            time.sleep(interval)
            self.monitor_workflow()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Bio-OS instance platform workflow submitter program.")
    parser.add_argument("--endpoint",
                        type=str,
                        help="Bio-OS instance platform endpoint",
                        default=DEFAULT_ENDPOINT)
    parser.add_argument(
        "--ak",
        type=str,
        help="Access_key for your Bio-OS instance platform account.")
    parser.add_argument(
        "--sk",
        type=str,
        help="Secret_key for your Bio-OS instance platform account.")

    parser.add_argument("--workspace_name",
                        type=str,
                        help="Target workspace name.")
    parser.add_argument("--workflow_name",
                        type=str,
                        help="Target workflow name.")
    parser.add_argument(
        "--input_json",
        type=str,
        help="The input_json file in Cromwell Womtools format.")
    parser.add_argument(
        "--data_model_name",
        type=str,
        help=
        "Intended name for the generated data_model on the Bio-OS instance platform workspace page.",
        default="dm")
    parser.add_argument(
        "--call_caching",
        action='store_true',
        default=True,
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--no_call_caching",
        dest="call_caching",
        action='store_false',
        help="Disable call_caching for the submission run.",
    )
    parser.add_argument('--submission_desc',
                        type=str,
                        help="Description for the submission run.",
                        default="Submit by pybioos.")
    parser.add_argument('--force_reupload',
                        action='store_true',
                        help="Force reupolad tos existed files.")

    parser.add_argument("--mount_tos",
                        action='store_true',
                        help="是否挂载tos",
                        default=False)

    parser.add_argument(
        "--monitor",
        action='store_true',
        help="Moniter the status of submission run until finishment.")
    parser.add_argument(
        "--monitor_interval",
        type=int,
        default=600,
        help="Time interval for query the status for the submission runs.")
    parser.add_argument(
        "--download_results",
        action='store_true',
        help="Download the submission run result files to local current path.")
    parser.add_argument("--download_dir",
                        type=str,
                        default=".",
                        help="本地保存下载结果的目录（默认当前目录）")
    return parser


def handle(args) -> str:
    login_to_bioos(
        access_key=args.ak,
        secret_key=args.sk,
        endpoint=args.endpoint,
    )
    bw = Bioos_workflow(workspace_name=args.workspace_name,
                        workflow_name=args.workflow_name)
    bw.preprocess2(input_json_file=args.input_json,
                   data_model_name=args.data_model_name,
                   submission_desc=args.submission_desc,
                   call_caching=args.call_caching,
                   force_reupload=args.force_reupload,
                   mount_tos=args.mount_tos)
    bw.submit_workflow_bioosapi()

    if args.monitor or args.download_results:
        try:
            bw.wait_for_runs(args.monitor_interval)
            for run in bw.runs:
                bw.logger.info("Run %s finished with status %s.", run.id, run.status)
            if bw.runs:
                time.sleep(60)
                bw.postprocess(download=args.download_results, download_dir=args.download_dir)
            else:
                bw.logger.warning("Submission %s finished without visible runs.", bw.submission_id)
        except Exception as exc:
            raise RuntimeError(
                f"Workflow was submitted. Submission ID: {bw.submission_id}. "
                f"Monitoring or result processing failed: {exc}"
            ) from exc

    message = (
        f"Workflow '{args.workflow_name}' submitted successfully. "
        f"Submission ID: {bw.submission_id}."
    )
    if bw.runs:
        run_ids = ", ".join(run.id for run in bw.runs)
        message += f" Run IDs: {run_ids}."
    return message


def bioos_workflow():
    parser = build_parser()
    parsed_args = parser.parse_args()
    try:
        message = handle(parsed_args)
        if message:
            print(message)
        sys.exit(0)
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)
