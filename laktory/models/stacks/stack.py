import json
import os
import re
import time
from copy import deepcopy
from pathlib import PurePosixPath
from typing import Any
from typing import ClassVar
from typing import Literal

import networkx as nx
from pydantic import Field
from pydantic import field_validator
from pydantic import model_validator

from laktory._current_user import current_user
from laktory._logger import get_logger
from laktory._settings import settings
from laktory.models.basechild import BaseChild
from laktory.models.basemodel import BaseModel
from laktory.models.pipeline.pipeline import Pipeline
from laktory.models.resources.databricks._renderablefile import RenderableFileMixin
from laktory.models.resources.databricks.accesscontrolruleset import (
    AccessControlRuleSet,
)
from laktory.models.resources.databricks.accessrequestdestinations import (
    AccessRequestDestinations,
)
from laktory.models.resources.databricks.accountfederationpolicy import (
    AccountFederationPolicy,
)
from laktory.models.resources.databricks.accountnetworkpolicy import (
    AccountNetworkPolicy,
)
from laktory.models.resources.databricks.accountsettingv2 import AccountSettingV2
from laktory.models.resources.databricks.aigatewaymcpservice import AiGatewayMcpService
from laktory.models.resources.databricks.aigatewaymodelproviderservice import (
    AiGatewayModelProviderService,
)
from laktory.models.resources.databricks.aigatewaymodelservice import (
    AiGatewayModelService,
)
from laktory.models.resources.databricks.aisearchendpoint import AiSearchEndpoint
from laktory.models.resources.databricks.aisearchindex import AiSearchIndex
from laktory.models.resources.databricks.alert import Alert
from laktory.models.resources.databricks.alertv2 import AlertV2
from laktory.models.resources.databricks.app import App
from laktory.models.resources.databricks.artifactallowlist import ArtifactAllowlist
from laktory.models.resources.databricks.budget import Budget
from laktory.models.resources.databricks.budgetpolicy import BudgetPolicy
from laktory.models.resources.databricks.catalog import Catalog
from laktory.models.resources.databricks.cluster import Cluster
from laktory.models.resources.databricks.clusterpolicy import ClusterPolicy
from laktory.models.resources.databricks.compliancesecurityprofileworkspacesetting import (
    ComplianceSecurityProfileWorkspaceSetting,
)
from laktory.models.resources.databricks.connection import Connection
from laktory.models.resources.databricks.credential import Credential
from laktory.models.resources.databricks.currentuser import CurrentUser
from laktory.models.resources.databricks.customappintegration import (
    CustomAppIntegration,
)
from laktory.models.resources.databricks.dashboard import Dashboard
from laktory.models.resources.databricks.dataclassificationcatalogconfig import (
    DataClassificationCatalogConfig,
)
from laktory.models.resources.databricks.dataqualitymonitor import DataQualityMonitor
from laktory.models.resources.databricks.dbfsfile import DbfsFile
from laktory.models.resources.databricks.defaultnamespacesetting import (
    DefaultNamespaceSetting,
)
from laktory.models.resources.databricks.defaultworkspacebaseenvironment import (
    DefaultWorkspaceBaseEnvironment,
)
from laktory.models.resources.databricks.directory import Directory
from laktory.models.resources.databricks.disablelegacyfeaturessetting import (
    DisableLegacyFeaturesSetting,
)
from laktory.models.resources.databricks.enhancedsecuritymonitoringworkspacesetting import (
    EnhancedSecurityMonitoringWorkspaceSetting,
)
from laktory.models.resources.databricks.entitlements import Entitlements
from laktory.models.resources.databricks.entitytagassignment import EntityTagAssignment
from laktory.models.resources.databricks.externallocation import ExternalLocation
from laktory.models.resources.databricks.externalmetadata import ExternalMetadata
from laktory.models.resources.databricks.file import File
from laktory.models.resources.databricks.gitcredential import GitCredential
from laktory.models.resources.databricks.globalinitscript import GlobalInitScript
from laktory.models.resources.databricks.grant import Grant
from laktory.models.resources.databricks.grants import Grants
from laktory.models.resources.databricks.group import Group
from laktory.models.resources.databricks.grouprole import GroupRole
from laktory.models.resources.databricks.instancepool import InstancePool
from laktory.models.resources.databricks.instanceprofile import InstanceProfile
from laktory.models.resources.databricks.ipaccesslist import IpAccessList
from laktory.models.resources.databricks.job import Job
from laktory.models.resources.databricks.library import Library
from laktory.models.resources.databricks.metastore import Metastore
from laktory.models.resources.databricks.metastoreassignment import MetastoreAssignment
from laktory.models.resources.databricks.metastoredataaccess import MetastoreDataAccess
from laktory.models.resources.databricks.mlflowexperiment import MLflowExperiment
from laktory.models.resources.databricks.mlflowmodel import MLflowModel
from laktory.models.resources.databricks.mlflowwebhook import MLflowWebhook
from laktory.models.resources.databricks.modelserving import ModelServing
from laktory.models.resources.databricks.mwscredentials import MwsCredentials
from laktory.models.resources.databricks.mwscustomermanagedkeys import (
    MwsCustomerManagedKeys,
)
from laktory.models.resources.databricks.mwslogdelivery import MwsLogDelivery
from laktory.models.resources.databricks.mwsnccprivateendpointrule import (
    MwsNccPrivateEndpointRule,
)
from laktory.models.resources.databricks.mwsnetworkconnectivityconfig import (
    MwsNetworkConnectivityConfig,
)
from laktory.models.resources.databricks.mwsnetworks import MwsNetworks
from laktory.models.resources.databricks.mwsprivateaccesssettings import (
    MwsPrivateAccessSettings,
)
from laktory.models.resources.databricks.mwsstorageconfigurations import (
    MwsStorageConfigurations,
)
from laktory.models.resources.databricks.mwsvpcendpoint import MwsVpcEndpoint
from laktory.models.resources.databricks.mwsworkspaces import MwsWorkspaces
from laktory.models.resources.databricks.notebook import Notebook
from laktory.models.resources.databricks.notificationdestination import (
    NotificationDestination,
)
from laktory.models.resources.databricks.obotoken import OboToken
from laktory.models.resources.databricks.permissionassignment import (
    PermissionAssignment,
)
from laktory.models.resources.databricks.permissions import Permissions
from laktory.models.resources.databricks.pipeline import Pipeline as DatabricksPipeline
from laktory.models.resources.databricks.policyinfo import PolicyInfo
from laktory.models.resources.databricks.postgresbranch import PostgresBranch
from laktory.models.resources.databricks.postgrescatalog import PostgresCatalog
from laktory.models.resources.databricks.postgrescdfconfig import PostgresCdfConfig
from laktory.models.resources.databricks.postgresdataapi import PostgresDataApi
from laktory.models.resources.databricks.postgresdatabase import PostgresDatabase
from laktory.models.resources.databricks.postgresendpoint import PostgresEndpoint
from laktory.models.resources.databricks.postgresproject import PostgresProject
from laktory.models.resources.databricks.postgresrole import PostgresRole
from laktory.models.resources.databricks.postgressnapshotschedule import (
    PostgresSnapshotSchedule,
)
from laktory.models.resources.databricks.postgressyncedtable import PostgresSyncedTable
from laktory.models.resources.databricks.pythonpackage import PythonPackage
from laktory.models.resources.databricks.query import Query
from laktory.models.resources.databricks.recipient import Recipient
from laktory.models.resources.databricks.registeredmodel import RegisteredModel
from laktory.models.resources.databricks.repo import Repo
from laktory.models.resources.databricks.restrictworkspaceadminssetting import (
    RestrictWorkspaceAdminsSetting,
)
from laktory.models.resources.databricks.schema import Schema
from laktory.models.resources.databricks.secret import Secret
from laktory.models.resources.databricks.secretscope import SecretScope
from laktory.models.resources.databricks.secretuc import SecretUc
from laktory.models.resources.databricks.serviceprincipal import ServicePrincipal
from laktory.models.resources.databricks.serviceprincipalfederationpolicy import (
    ServicePrincipalFederationPolicy,
)
from laktory.models.resources.databricks.serviceprincipalsecret import (
    ServicePrincipalSecret,
)
from laktory.models.resources.databricks.share import Share
from laktory.models.resources.databricks.shareprovider import ShareProvider
from laktory.models.resources.databricks.sqlglobalconfig import SqlGlobalConfig
from laktory.models.resources.databricks.storagecredential import StorageCredential
from laktory.models.resources.databricks.systemschema import SystemSchema
from laktory.models.resources.databricks.table import Table
from laktory.models.resources.databricks.tagpolicy import TagPolicy
from laktory.models.resources.databricks.token import Token
from laktory.models.resources.databricks.user import User
from laktory.models.resources.databricks.vectorsearchendpoint import (
    VectorSearchEndpoint,
)
from laktory.models.resources.databricks.vectorsearchindex import VectorSearchIndex
from laktory.models.resources.databricks.volume import Volume
from laktory.models.resources.databricks.warehouse import Warehouse
from laktory.models.resources.databricks.workspacebaseenvironment import (
    WorkspaceBaseEnvironment,
)
from laktory.models.resources.databricks.workspacebinding import WorkspaceBinding
from laktory.models.resources.databricks.workspaceconf import WorkspaceConf
from laktory.models.resources.databricks.workspaceentitytagassignment import (
    WorkspaceEntityTagAssignment,
)
from laktory.models.resources.databricks.workspacefile import WorkspaceFile
from laktory.models.resources.databricks.workspacenetworkoption import (
    WorkspaceNetworkOption,
)
from laktory.models.resources.databricks.workspacesettingv2 import WorkspaceSettingV2
from laktory.models.resources.databricks.workspacetree import WorkspaceTree
from laktory.models.resources.providers.awsprovider import AWSProvider
from laktory.models.resources.providers.azureprovider import AzureProvider
from laktory.models.resources.providers.baseprovider import BaseProvider
from laktory.models.resources.providers.databricksprovider import DatabricksProvider

logger = get_logger(__name__)

DIRPATH = "./"

_WS_TOKEN_CACHE = ".laktory.ws-backend-token.json"

# Reserved `settings.workspace_root` value that auto-computes a
# user/stack/env-scoped deployment root (see `Stack._resolve_workspace_root`).
USER_ROOT_SENTINEL = "user_root"

_WORKSPACE_ROOT_ENV_VAR = "LAKTORY_WORKSPACE_ROOT"


def _resolve_databricks_provider_and_user(env):
    """Find a `DatabricksProvider` among `env`'s resources and resolve the
    live current user via the Databricks SDK.

    Returns `(db_provider, workspace_client, user)`, where `user` is the
    `databricks.sdk.service.iam.User` returned by `current_user.me()`, or
    `(None, None, None)` if no `DatabricksProvider` is present in the stack.
    """
    db_provider = None
    for r in env.resources._get_all(providers_only=True).values():
        for _r in r.core_resources:
            if isinstance(_r, DatabricksProvider):
                db_provider = _r
                break
        if db_provider:
            break

    if db_provider is None:
        return None, None, None

    # Called before the stack-wide `inject_vars()` pass (so that resolving
    # `workspace_root: "user_root"` doesn't itself depend on it - see
    # `Stack._resolve_workspace_root`), so credentials may still be raw
    # `${vars.x}` templates. Resolve them on this provider alone.
    db_provider = db_provider.inject_vars(vars=env.variables)

    wc = db_provider.workspace_client
    return db_provider, wc, wc.current_user.me()


_CURRENT_USER_REFERENCE_PATTERN = re.compile(r"current_user\.[a-zA-Z_]")


def _references_current_user(env) -> bool:
    """Cheap textual scan for a `current_user.x` reference anywhere in the
    (not yet variable-resolved) stack - either the plain `${current_user.x}`
    form or `current_user.x` inside a `${{ <expr> }}` expression - so the
    live Databricks SDK username lookup is only made when actually needed.
    `${current_user.x}` is opt-in and must never trigger a surprise network
    call for a stack that doesn't reference it.
    """
    dump = json.dumps(env.model_dump(mode="json", exclude_unset=True), default=str)
    return _CURRENT_USER_REFERENCE_PATTERN.search(dump) is not None


def _scoped_workspace_root(stack_name: str, env_name: str | None) -> str:
    """Build the stack/env-scoped root used as the default
    `settings.workspace_root` of a stack. Always trailing-slash-terminated -
    some call sites (e.g. the LDP orchestrator) concatenate onto
    `settings.workspace_root` with plain string formatting rather than
    `Path(...)` joining.
    """
    root = f"/.laktory/{stack_name}/"
    if env_name:
        root = f"{root}{env_name}/"
    return root


def _user_workspace_root(username: str, stack_name: str, env_name: str | None) -> str:
    """Build the shared user/stack/env-scoped root used by both
    `settings.workspace_root: "user_root"` and the `backend.databricks_workspace`
    Terraform state path, so the two can never drift apart: the scoped default
    root, under the user's home directory.
    """
    return f"/Users/{username}{_scoped_workspace_root(stack_name, env_name)}"


def _get_cached_ws_token(wc, cache_path: str) -> str:
    """Return a Databricks PAT suitable for HTTP Basic auth, caching it on disk.

    Creates a new PAT only when no cached token exists or the cached token
    expires within 24 hours. The cache file lives alongside stack.tf.json so
    it is scoped to the build directory and stays out of source control.
    """
    if os.path.exists(cache_path):
        try:
            with open(cache_path, encoding="utf-8-sig") as f:
                cached = json.load(f)
            expires_at = cached.get("expires_at")
            if expires_at is None or expires_at > time.time() + 86400:
                return cached["token"]
            # Token expires within 24 hours - delete and rotate
            try:
                wc.tokens.delete(token_id=cached["token_id"])
            except Exception:
                pass
        except Exception:
            pass

    result = wc.tokens.create(comment="laktory-tfstate (auto-generated)")
    expiry_ms = result.token_info.expiry_time
    cached = {
        "token": result.token_value,
        "token_id": result.token_info.token_id,
        "expires_at": expiry_ms / 1000 if expiry_ms else None,
    }
    os.makedirs(os.path.dirname(cache_path) or ".", exist_ok=True)
    with open(cache_path, "w", encoding="utf-8") as f:
        json.dump(cached, f, indent=2)

    return result.token_value


def _resolve_db_token(provider) -> str:
    """Return a concrete Databricks Bearer token for any supported auth method."""
    if provider.token:
        return provider.token

    try:
        headers = provider.workspace_client.config.authenticate()
        auth = headers.get("Authorization", "")
        return auth.removeprefix("Bearer ").removeprefix("Basic ")
    except Exception as exc:
        raise ValueError(
            "backend.databricks_workspace: could not resolve a Databricks token from "
            "the provider credentials. Ensure at least one auth method is configured "
            "(token, client_id/secret, azure_client_id/secret, profile). "
            f"Original error: {exc}"
        ) from exc


class Terraform(BaseModel):
    backend: dict[str, Any] | None = Field(
        None,
        description=(
            "Terraform backend configuration. Accepts any standard Terraform backend "
            "block (e.g. `azurerm`, `s3`, `http`). Additionally, the special key "
            "`databricks_workspace: true` auto-configures a Terraform HTTP backend "
            "that stores state as a workspace file in the current Databricks user's "
            "directory at "
            "`/Users/{user}/.laktory/{stack}/{env}/state/terraform.tfstate`. "
            "No external storage account is required."
        ),
    )


class LaktorySettings(BaseModel):
    """
    Laktory Settings
    """

    # Whether validation pushes the settings onto the global settings singleton
    _push_to_singleton: ClassVar[bool] = True

    dataframe_backend: str = Field(
        None,
        description=(
            "DataFrame backend (`POLARS` / `PYSPARK`). Default: `PYSPARK` (from "
            "`LAKTORY_DATAFRAME_BACKEND`)."
        ),
    )
    dataframe_api: Literal["NARWHALS", "NATIVE"] = Field(
        None,
        description=(
            "DataFrame API (`NARWHALS` / `NATIVE`). Default: `NARWHALS` (from "
            "`LAKTORY_DATAFRAME_API`)."
        ),
    )
    workspace_root: str = Field(
        None,
        description=(
            "Root directory of a Databricks Workspace (excluding `'/Workspace') to which "
            "databricks objects like notebooks and workspace files are deployed. Default: "
            "`/.laktory/{stack_name}/{env_name}/` (`/.laktory/{stack_name}/` without "
            "environment). Set to the reserved value `'user_root'` to auto-compute "
            "`/Users/{you}/.laktory/{stack_name}/{env_name}/` instead. Requires a "
            "`DatabricksProvider` in the stack (resolves your username via a live SDK call). "
            "See [Laktory Settings](../../../concepts/laktorysettings.md#workspace-root)."
        ),
    )
    runtime_root: str = Field(
        None,
        description=(
            "Laktory cache root directory. Used when a pipeline needs to write "
            "checkpoint files. Default: `/.laktory/` (DBFS on Databricks) for "
            "`LAKEFLOW_JOB` and `LAKEFLOW_DECLARATIVE_PIPELINE` orchestrators, "
            "`./.laktory/` otherwise. On workspaces without DBFS, set this to a Unity "
            "Catalog Volume path instead, e.g. "
            "`/Volumes/{catalog}/{schema}/{volume}/{path}/`. See "
            "[Laktory Settings](../../../concepts/laktorysettings.md#runtime-root)."
        ),
    )
    build_root: str = Field(
        "",
        description="""
        Local directory where pipeline config JSON and resource files are written during
        build. Defaults to the Laktory cache directory. Use when deployment is delegated
        to third parties like Databricks Declarative Bundles.
        """,
    )

    @model_validator(mode="after")
    def apply_settings(self) -> Any:
        # `${resources.x.y}` is Terraform-native interpolation syntax, never
        # resolved by Laktory's own `${...}` engine (see `laktory/_parsers.py`)
        # - so it can never become a real value here. Fail loudly instead of
        # silently pushing a broken literal onto the global settings.
        for key in type(self).model_fields:
            value = getattr(self, key)
            if isinstance(value, str) and "${resources." in value:
                raise ValueError(
                    f"settings.{key} = {value!r} contains a '${{resources...}}' "
                    "reference, which cannot be resolved inside the 'settings:' "
                    "block - it is resolved by Terraform itself at plan/apply time."
                )

        if self.dataframe_backend:
            settings.dataframe_backend = self.dataframe_backend

        if not self._push_to_singleton:
            return self

        # The "user_root" sentinel is a placeholder for Stack._resolve_workspace_root()
        # to compute a real path from - unlike an unresolved ${vars.x} template,
        # it reads exactly like a plausible (if wrong) literal directory name, so
        # it must never be pushed onto the singleton as-is.
        if self.workspace_root and self.workspace_root != USER_ROOT_SENTINEL:
            settings.workspace_root = self.workspace_root

        if self.runtime_root:
            settings.runtime_root = self.runtime_root

        if self.dataframe_api:
            settings.dataframe_api = self.dataframe_api

        if self.build_root:
            settings.build_root = self.build_root

        return self


class StackResources(BaseModel):
    """
    Resources definition for a given stack or stack environment.
    """

    databricks_accesscontrolrulesets: dict[str, AccessControlRuleSet] = {}
    databricks_accessrequestdestinations: dict[str, AccessRequestDestinations] = {}
    databricks_accountfederationpolicies: dict[str, AccountFederationPolicy] = {}
    databricks_accountnetworkpolicies: dict[str, AccountNetworkPolicy] = {}
    databricks_accountsettingsv2: dict[str, AccountSettingV2] = {}
    databricks_aigatewaymcpservices: dict[str, AiGatewayMcpService] = {}
    databricks_aigatewaymodelproviderservices: dict[
        str, AiGatewayModelProviderService
    ] = {}
    databricks_aigatewaymodelservices: dict[str, AiGatewayModelService] = {}
    databricks_aisearchendpoints: dict[str, AiSearchEndpoint] = {}
    databricks_aisearchindexes: dict[str, AiSearchIndex] = {}
    databricks_alerts: dict[str, Alert] = {}
    databricks_alertsv2: dict[str, AlertV2] = {}
    databricks_apps: dict[str, App] = {}
    databricks_artifactallowlists: dict[str, ArtifactAllowlist] = {}
    databricks_budgets: dict[str, Budget] = {}
    databricks_budgetpolicies: dict[str, BudgetPolicy] = {}
    databricks_catalogs: dict[str, Catalog] = {}
    databricks_clusterpolicies: dict[str, ClusterPolicy] = {}
    databricks_clusters: dict[str, Cluster] = {}
    databricks_compliancesecurityprofileworkspacesettings: dict[
        str, ComplianceSecurityProfileWorkspaceSetting
    ] = {}
    databricks_connections: dict[str, Connection] = {}
    databricks_credentials: dict[str, Credential] = {}
    databricks_currentusers: dict[str, CurrentUser] = {}
    databricks_customappintegrations: dict[str, CustomAppIntegration] = {}
    databricks_dashboards: dict[str, Dashboard] = {}
    databricks_dataclassificationcatalogconfigs: dict[
        str, DataClassificationCatalogConfig
    ] = {}
    databricks_dbfsfiles: dict[str, DbfsFile] = {}
    databricks_defaultnamespacesettings: dict[str, DefaultNamespaceSetting] = {}
    databricks_defaultworkspacebaseenvironments: dict[
        str, DefaultWorkspaceBaseEnvironment
    ] = {}
    databricks_directories: dict[str, Directory] = {}
    databricks_disablelegacyfeaturessettings: dict[
        str, DisableLegacyFeaturesSetting
    ] = {}
    databricks_enhancedsecuritymonitoringworkspacesettings: dict[
        str, EnhancedSecurityMonitoringWorkspaceSetting
    ] = {}
    databricks_entitlements: dict[str, Entitlements] = {}
    databricks_entitytagassignments: dict[str, EntityTagAssignment] = {}
    databricks_pipelines: dict[str, DatabricksPipeline] = {}
    databricks_externallocations: dict[str, ExternalLocation] = {}
    databricks_externalmetadata: dict[str, ExternalMetadata] = {}
    databricks_files: dict[str, File] = {}
    databricks_gitcredentials: dict[str, GitCredential] = {}
    databricks_globalinitscripts: dict[str, GlobalInitScript] = {}
    databricks_grant: dict[str, Grant] = {}
    databricks_grants: dict[str, Grants] = {}
    databricks_groups: dict[str, Group] = {}
    databricks_grouproles: dict[str, GroupRole] = {}
    databricks_instancepools: dict[str, InstancePool] = {}
    databricks_instanceprofiles: dict[str, InstanceProfile] = {}
    databricks_ipaccesslists: dict[str, IpAccessList] = {}
    databricks_jobs: dict[str, Job] = {}
    databricks_libraries: dict[str, Library] = {}
    databricks_metastoreassignments: dict[str, MetastoreAssignment] = {}
    databricks_metastoredataaccesses: dict[str, MetastoreDataAccess] = {}
    databricks_metastores: dict[str, Metastore] = {}
    databricks_mlflowexperiments: dict[str, MLflowExperiment] = {}
    databricks_mlflowmodels: dict[str, MLflowModel] = {}
    databricks_mlflowwebhooks: dict[str, MLflowWebhook] = {}
    databricks_modelservings: dict[str, ModelServing] = {}
    databricks_mwscredentials: dict[str, MwsCredentials] = {}
    databricks_mwscustomermanagedkeys: dict[str, MwsCustomerManagedKeys] = {}
    databricks_mwslogdeliveries: dict[str, MwsLogDelivery] = {}
    databricks_mwsnccprivateendpointrules: dict[str, MwsNccPrivateEndpointRule] = {}
    databricks_networkconnectivityconfig: dict[str, MwsNetworkConnectivityConfig] = {}
    databricks_mwsnetworks: dict[str, MwsNetworks] = {}
    databricks_mwsprivateaccesssettings: dict[str, MwsPrivateAccessSettings] = {}
    databricks_mwsstorageconfigurations: dict[str, MwsStorageConfigurations] = {}
    databricks_mwsvpcendpoints: dict[str, MwsVpcEndpoint] = {}
    databricks_mwsworkspaces: dict[str, MwsWorkspaces] = {}
    databricks_notebooks: dict[str, Notebook] = {}
    databricks_notificationdestinations: dict[str, NotificationDestination] = {}
    databricks_obotokens: dict[str, OboToken] = {}
    databricks_permissionassignments: dict[str, PermissionAssignment] = {}
    databricks_permissions: dict[str, Permissions] = {}
    databricks_policyinfos: dict[str, PolicyInfo] = {}
    databricks_dataqualitymonitors: dict[str, DataQualityMonitor] = {}
    databricks_postgresbranches: dict[str, PostgresBranch] = {}
    databricks_postgrescatalogs: dict[str, PostgresCatalog] = {}
    databricks_postgrescdfconfigs: dict[str, PostgresCdfConfig] = {}
    databricks_postgresdataapis: dict[str, PostgresDataApi] = {}
    databricks_postgresdatabases: dict[str, PostgresDatabase] = {}
    databricks_postgresendpoints: dict[str, PostgresEndpoint] = {}
    databricks_postgresprojects: dict[str, PostgresProject] = {}
    databricks_postgresroles: dict[str, PostgresRole] = {}
    databricks_postgressnapshotschedules: dict[str, PostgresSnapshotSchedule] = {}
    databricks_postgressyncedtables: dict[str, PostgresSyncedTable] = {}
    databricks_pythonpackages: dict[str, PythonPackage] = {}
    databricks_queries: dict[str, Query] = {}
    databricks_recipients: dict[str, Recipient] = {}
    databricks_registeredmodels: dict[str, RegisteredModel] = {}
    databricks_repos: dict[str, Repo] = {}
    databricks_restrictworkspaceadminssettings: dict[
        str, RestrictWorkspaceAdminsSetting
    ] = {}
    databricks_schemas: dict[str, Schema] = {}
    databricks_secrets: dict[str, Secret] = {}
    databricks_secretscopes: dict[str, SecretScope] = {}
    databricks_secretucs: dict[str, SecretUc] = {}
    databricks_serviceprincipals: dict[str, ServicePrincipal] = {}
    databricks_serviceprincipalfederationpolicies: dict[
        str, ServicePrincipalFederationPolicy
    ] = {}
    databricks_serviceprincipalsecrets: dict[str, ServicePrincipalSecret] = {}
    databricks_shares: dict[str, Share] = {}
    databricks_shareproviders: dict[str, ShareProvider] = {}
    databricks_sqlglobalconfigs: dict[str, SqlGlobalConfig] = {}
    databricks_storagecredentials: dict[str, StorageCredential] = {}
    databricks_systemschemas: dict[str, SystemSchema] = {}
    databricks_tables: dict[str, Table] = {}
    databricks_tagpolicies: dict[str, TagPolicy] = {}
    databricks_tokens: dict[str, Token] = {}
    databricks_users: dict[str, User] = {}
    databricks_vectorsearchendpoints: dict[str, VectorSearchEndpoint] = {}
    databricks_vectorsearchindexes: dict[str, VectorSearchIndex] = {}
    databricks_volumes: dict[str, Volume] = {}
    databricks_warehouses: dict[str, Warehouse] = {}
    databricks_workspacebaseenvironments: dict[str, WorkspaceBaseEnvironment] = {}
    databricks_workspacebindings: dict[str, WorkspaceBinding] = {}
    databricks_workspaceconfs: dict[str, WorkspaceConf] = {}
    databricks_workspaceentitytagassignments: dict[
        str, WorkspaceEntityTagAssignment
    ] = {}
    databricks_workspacefiles: dict[str, WorkspaceFile | PythonPackage] = {}
    databricks_workspacenetworkoptions: dict[str, WorkspaceNetworkOption] = {}
    databricks_workspacesettingsv2: dict[str, WorkspaceSettingV2] = {}
    databricks_workspacetrees: dict[str, WorkspaceTree | PythonPackage] = {}
    pipelines: dict[str, Pipeline] = {}
    providers: dict[str, AWSProvider | AzureProvider | DatabricksProvider] = {}

    @field_validator("providers", mode="before")
    @classmethod
    def route_providers_by_key(cls, v):
        """Use the provider key name (Terraform convention) as the discriminator.

        AWSProvider and DatabricksProvider share fields like `profile` and `token`,
        so Pydantic's union matching is ambiguous. The key name is the explicit
        source of truth: `databricks[...]` → DatabricksProvider, `aws[...]` →
        AWSProvider, `azure[rm][...]` → AzureProvider.
        """
        if not isinstance(v, dict):
            return v
        result = {}
        for key, value in v.items():
            if not isinstance(value, dict):
                result[key] = value
                continue
            base = key.split(".")[0].lower()
            if base == "databricks":
                result[key] = DatabricksProvider.model_validate(value)
            elif base == "aws":
                result[key] = AWSProvider.model_validate(value)
            elif base in ("azure", "azurerm"):
                result[key] = AzureProvider.model_validate(value)
            else:
                result[key] = value
        return result

    @model_validator(mode="after")
    def update_resource_names(self) -> Any:
        for k, r in self._get_all().items():
            if r.resource_options.name and k != r.resource_options.name:
                raise ValueError(
                    f"Provided resource name {r.resource_options.name} does not match provided key {k}"
                )
            r.resource_options.name = k
        return self

    @model_validator(mode="after")
    def validate_shared_sinks(self) -> Any:
        from laktory.models.pipeline.pipeline import Pipeline

        Pipeline.validate_shared_sinks_across_pipelines(list(self.pipelines.values()))
        return self

    def _get_all(self, providers_excluded=False, providers_only=False):
        resources = {}
        for resource_type in type(self).model_fields.keys():
            if resource_type in ["variables"]:
                continue

            for resource_name, _r in getattr(self, resource_type).items():
                if resource_name in resources:
                    raise ValueError(
                        f"Stack resource names are not unique. '{resource_name}' is already used."
                    )

                if providers_excluded and isinstance(_r, BaseProvider):
                    continue

                if providers_only and not isinstance(_r, BaseProvider):
                    continue

                resources[resource_name] = _r

        return resources


class EnvironmentLaktorySettings(LaktorySettings):
    """
    Laktory Settings overwrite for a specific environment, merged field by field
    over the stack settings.
    """

    # Only the settings of the selected environment, merged over the stack
    # settings in `Stack.get_env()`, are pushed onto the settings singleton.
    _push_to_singleton: ClassVar[bool] = False


class EnvironmentSettings(BaseModel):
    """
    Settings overwrite for a specific environments
    """

    resources: Any = Field(
        None,
        description="""
    Dictionary of resources to be deployed. Each key should be a resource type and each value should be a dictionary of
    resources who's keys are the resource names and the values the resources definitions.
    """,
    )
    settings: EnvironmentLaktorySettings = Field(
        None,
        description="Laktory settings, merged field by field over the stack settings.",
    )
    variables: dict[str, Any] = Field(
        None,
        description="Dictionary of variables made available in the resources definition.",
    )
    terraform: Terraform = Field(Terraform(), description="Terraform-specific settings")


def _deep_copy(model: BaseModel) -> BaseModel:
    if isinstance(model, BaseChild):
        # Skips `update_from_parent()`, costly for pipelines (job tasks)
        return model._copy_tree()
    return model.model_copy(deep=True)


def _copy_overridden_resources(
    resources: StackResources, overrides: dict
) -> StackResources:
    """Copy of `resources` with a deep copy of each resource in `overrides`."""
    update = {}
    for rtype, roverrides in overrides.items():
        current = getattr(resources, rtype, None)
        if not isinstance(current, dict) or not isinstance(roverrides, dict):
            continue
        update[rtype] = {
            k: _deep_copy(r) if k in roverrides and isinstance(r, BaseModel) else r
            for k, r in current.items()
        }
    return resources.model_copy(update=update)


class Stack(BaseModel):
    """
    The Stack defines a collection of deployable resources, the deployment
    configuration, some variables and the environment-specific settings.

    Examples
    --------
    ```py
    from laktory import models

    stack = models.Stack(
        name="workspace",
        resources={
            "databricks_pipelines": {
                "pl-stock-prices": {
                    "name": "pl-stock-prices",
                    "development": "${vars.is_dev}",
                    "libraries": [
                        {"notebook": {"path": "/pipelines/dlt_brz_template.py"}},
                    ],
                }
            },
            "databricks_jobs": {
                "job-stock-prices": {
                    "name": "job-stock-prices",
                    "job_clusters": [
                        {
                            "job_cluster_key": "main",
                            "new_cluster": {
                                "spark_version": "16.3.x-scala2.12",
                                "node_type_id": "Standard_DS3_v2",
                            },
                        }
                    ],
                    "tasks": [
                        {
                            "task_key": "ingest",
                            "job_cluster_key": "main",
                            "notebook_task": {
                                "notebook_path": "/.laktory/jobs/ingest_stock_prices.py",
                            },
                        },
                        {
                            "task_key": "pipeline",
                            "depends_on": [{"task_key": "ingest"}],
                            "pipeline_task": {
                                "pipeline_id": "${resources.dlt-pl-stock-prices.id}",
                            },
                        },
                    ],
                }
            },
        },
        variables={
            "org": "okube",
        },
        environments={
            "dev": {
                "variables": {
                    "is_dev": True,
                }
            },
            "prod": {
                "variables": {
                    "is_dev": False,
                }
            },
        },
    )
    ```
    References
    ----------
    * [Stack](https://www.laktory.ai/concepts/stack/)
    """

    iac_backend: Literal["terraform"] = Field(
        "terraform",
        description="IaC backend used for deployment.",
        validation_alias="backend",  # TODO: Supported for backward compatibility
    )
    description: str = Field(None, description="Description of the stack")
    environments: dict[str, EnvironmentSettings] = Field(
        {},
        description="Environment-specific overwrite of config, resources or variables arguments.",
    )
    name: str = Field(
        ...,
        description="Name of the stack.",
    )
    organization: str | None = Field(None, description="Organization")
    resources: StackResources | None = Field(
        StackResources(),
        description="""
    Dictionary of resources to be deployed. Each key should be a resource type and each value should be a dictionary of
    resources who's keys are the resource names and the values the resources definitions.
    """,
    )
    settings: LaktorySettings = Field(None, description="Laktory settings")
    terraform: Terraform = Field(Terraform(), description="Terraform-specific settings")
    variables: dict[str, Any] = Field(
        {},
        description="Dictionary of variables made available in the resources definition.",
    )

    @model_validator(mode="before")
    @classmethod
    def apply_settings(cls, data: Any) -> Any:
        """Required to apply settings before instantiating resources and setting default values"""
        settings = data.get("settings", None)
        if settings:
            if not isinstance(settings, dict):
                settings = settings.model_dump(exclude_unset=True)
            LaktorySettings(**settings)

        return data

    # ----------------------------------------------------------------------- #
    # Methods                                                                 #
    # ----------------------------------------------------------------------- #

    def inject_vars(self, inplace: bool = False, vars: dict = None, objs: dict = None):
        """
        Same as `BaseModel.inject_vars()`, but resolves `self.settings` and
        pushes it onto the global `laktory._settings.settings` singleton
        first, deterministically, before resolving the rest of the stack.

        `BaseModel.inject_vars()` injects simple fields (e.g. `name`) before
        models such as `settings`, and may skip re-resolution entirely via its
        result cache, so `settings` is not guaranteed to be resolved - and
        pushed onto the singleton - before other fields (e.g. a `${settings.x}`
        reference elsewhere in the stack) are substituted in the same pass.
        """
        if self.settings is not None:
            merged_vars = deepcopy({**(vars or {}), **self.variables})
            self.settings.inject_vars(vars=merged_vars, objs=objs).apply_settings()

        return super().inject_vars(inplace=inplace, vars=vars, objs=objs)

    def _resolve_workspace_root(self, env: "Stack", env_name: str | None):
        """Resolve `env.settings.workspace_root` into a concrete path and push
        it onto `env.settings` (and, via `apply_settings()`, the global
        settings singleton):

        - unset: scoped default `/.laktory/{stack_name}/{env_name}/`, unless
          the `LAKTORY_WORKSPACE_ROOT` environment variable is set
        - `"user_root"` (also through a `${vars.x}` variable):
          `/Users/{you}/.laktory/{stack_name}/{env_name}/`
        - any other value: left as is

        Also resolves the `${current_user.x}` template namespace (see
        `laktory/_current_user.py`) if referenced anywhere in the stack -
        both need the exact same live Databricks SDK username lookup, made
        at most once here. The lookup requires a `DatabricksProvider` in the
        stack - same requirement as `backend.databricks_workspace`.

        Returns the `(db_provider, workspace_client, username)` it resolved
        (or `(None, None, None)` if no lookup was needed), so a caller that
        also needs to resolve `backend.databricks_workspace` in the same pass
        (`to_terraform()`) can reuse it instead of making a second, redundant
        `current_user.me()` API call.
        """
        if env.settings is None:
            env.settings = LaktorySettings()

        workspace_root = env.settings.workspace_root
        if workspace_root and "${" in workspace_root:
            # Resolved on a copy: a value other than the sentinel stays a
            # template, resolved with the rest of the stack in `inject_vars()`.
            workspace_root = env.settings.inject_vars(vars=env.variables).workspace_root

        if workspace_root is None and _WORKSPACE_ROOT_ENV_VAR not in os.environ:
            env.settings.workspace_root = _scoped_workspace_root(env.name, env_name)
            env.settings.apply_settings()

        needs_root = workspace_root == USER_ROOT_SENTINEL
        needs_current_user = _references_current_user(env)

        if not needs_root and not needs_current_user:
            return None, None, None

        db_provider, wc, user = _resolve_databricks_provider_and_user(env)
        if db_provider is None:
            if needs_root:
                raise ValueError(
                    f"settings.workspace_root: '{USER_ROOT_SENTINEL}' requires a "
                    "DatabricksProvider in the stack."
                )
            raise ValueError(
                "'${current_user.x}' requires a DatabricksProvider in the stack."
            )
        username = user.user_name

        if needs_root:
            env.settings.workspace_root = _user_workspace_root(
                username, env.name, env_name
            )
            env.settings.apply_settings()

        if needs_current_user:
            current_user.user_name = username
            current_user.display_name = user.display_name

        return db_provider, wc, username

    def _get_resolved_env(self, env_name: str | None, vars: dict = None):
        """
        Stack of environment `env_name`, as deployed: environment overrides
        merged, `vars` (e.g. CLI `--var`) merged over the stack and
        environment variables, `settings.workspace_root` and
        `${current_user.x}` resolved, and variables injected. Used by
        `build()`, `to_terraform()` and the `Dispatcher`, so that they all
        resolve the same names.

        Returns the injected stack and the `(db_provider, workspace_client,
        username)` of `_resolve_workspace_root()`.
        """
        env = self.get_env(env_name=env_name)
        if vars:
            env = env.model_copy(update={"variables": {**env.variables, **vars}})

        # Must run before `env.inject_vars()`: that call also caches
        # `core_resources` (and any `depends_on` baked into it) on every
        # resource in the stack, so resolving `workspace_root` afterward
        # would leave resource names computed from the not-yet-resolved
        # root frozen in already-cached `depends_on` entries, out of sync
        # with the final resource names.
        resolved = self._resolve_workspace_root(env, env_name)

        return env.inject_vars(), resolved

    def build(self, env_name: str | None, inject_vars: bool = True, vars: dict = None):
        """
        Build stack artifacts before preview or deploy.

        Pipeline config JSON files are written to the location determined by
        ``settings.build_root`` (when set in ``stack.yaml`` under
        ``settings:``) or the default Laktory cache directory. For Databricks
        Asset Bundles users, set ``settings.build_root`` to a
        project-local path (e.g. ``.laktory/.resources/``) so that DABs can
        sync the files to the workspace.

        Parameters
        ----------
        env_name:
            Name of the environment
        inject_vars:
            Inject stack variables
        vars:
            Additional variables that override stack and environment variables.
        """

        logger.info("Building artifacts...")

        # Gated on `inject_vars` because `to_terraform()` calls
        # `env.build(env_name=None, inject_vars=False)` internally on an
        # already-resolved `env` - that internal call must not resolve it again
        # with the wrong (None) env_name.
        if inject_vars:
            env, _ = self._get_resolved_env(env_name, vars=vars)
        else:
            env = self.get_env(env_name=env_name)

        if env.resources is None:
            return

        for k, r in env.resources._get_all(providers_excluded=True).items():
            if isinstance(r, PythonPackage):
                r.build()

        logger.info("Writing pipeline config files...")
        for k, r in env.resources._get_all(providers_excluded=True).items():
            if isinstance(r, Pipeline):
                orchestrator = r.orchestrator
                if not orchestrator:
                    logger.warning(
                        f"Pipeline '{r.name}' has no orchestrator. Skipping."
                    )
                    continue

                # Orchestrator fields derived from `settings.workspace_root`
                # (e.g. a LAKEFLOW_JOB task's `filepath`, a
                # LAKEFLOW_DECLARATIVE_PIPELINE's `config_filepath`
                # configuration entry) are computed by `update_from_parent()`,
                # which first runs at initial model construction/validation -
                # before `_resolve_workspace_root()` (above) has had a chance
                # to resolve `workspace_root`. Re-run it now so those fields
                # reflect the resolved root.
                orchestrator.update_from_parent()

                config_file = getattr(r.orchestrator, "config_file", None)
                if config_file:
                    config_file.build()

        logger.info("Rendering variable-templated file content...")
        for k, r in env.resources._get_all(providers_excluded=True).items():
            # Includes nested files (e.g. `WorkspaceTree` files, `Volume.files`)
            for _r in r.core_resources:
                if isinstance(_r, RenderableFileMixin) and _r.render_vars:
                    _r.build(vars=env.variables)

        logger.info("Build completed.")

    def _apply_env_overrides(
        self, env: EnvironmentSettings, env_name: str | None = None
    ) -> "Stack":
        """
        Return a new Stack where *env*'s settings are merged on top of this
        stack's defaults.

        Merge rules
        -----------
        - ``variables`` and ``settings``: key-by-key merge; env values take
          precedence over stack defaults.  Keys present only in the stack are
          preserved; keys present only in the env are added; keys present in
          both use the env value.
        - All other fields (``resources``, ``terraform``, …): env value
          replaces the stack default entirely when set.
        - ``environments`` is cleared on the returned copy (already resolved).

        Overrides are merged in place, so the overridden models (resources,
        ``terraform``, ...) are deep copied first: the stack itself, and the
        other environments built from it, are left untouched.
        """
        overrides = env.model_dump(exclude_unset=True)
        update = {"environments": {}}
        for key, value in overrides.items():
            current = getattr(self, key, None)
            if key == "resources" and isinstance(value, dict) and current is not None:
                update[key] = _copy_overridden_resources(current, value)
            elif isinstance(current, BaseModel) and key != "settings":
                update[key] = current.model_copy(deep=True)
        merged = self._copy(update=update)
        loc = ("environments", env_name) if env_name else ()
        merged.update(overrides, _loc=loc)
        return merged

    def _copy(self, update: dict | None = None) -> "Stack":
        """Shallow copy of the stack, with its own `variables` and `settings`,
        so that merging environment overrides (merged in place) and resolving
        settings (e.g. `workspace_root`) don't mutate the stack itself."""
        update = {"variables": dict(self.variables), **(update or {})}
        if self.settings is not None:
            update["settings"] = self.settings.model_copy()
        return self.model_copy(update=update)

    def get_env(self, env_name: str | None):
        """
        Complete definition the stack for a given environment. It takes into
        account both the default stack values and environment-specific
        overwrites.

        Parameters
        ----------
        env_name:
            Name of the environment

        Returns
        -------
        :
            Environment definitions.
        """

        if env_name is None:
            return self._copy()

        if env_name not in self.environments.keys():
            raise ValueError(f"Environment '{env_name}' is not declared in the stack.")

        return self._apply_env_overrides(self.environments[env_name], env_name)

    # ----------------------------------------------------------------------- #
    # Helpers                                                                 #
    # ----------------------------------------------------------------------- #

    @staticmethod
    def _expand_virtual_depends_on(resources: dict, virtual_children: dict) -> None:
        """Expand `depends_on` entries that reference a virtual resource into
        references to each of its concrete child resources. Virtual resources
        emit no Terraform block of their own, so depending on one means depending
        on every resource it generates.

        A name is only expanded when it does not also exist as a concrete
        resource. When a virtual resource shares its name with one of its
        children (e.g. a `Pipeline` and its `LakeflowJobOrchestrator` are both
        named `pl-foo`), the reference resolves to that concrete Terraform block
        directly - expanding it would make the child depend on itself and its
        siblings, creating a cycle."""
        pattern = re.compile(r"^\$\{resources\.([^}.]+)\}$")
        for _r in resources.values():
            do = _r.resource_options.depends_on
            if not do:
                continue
            expanded = []
            changed = False
            for dep in do:
                m = pattern.match(dep)
                if m and m.group(1) in virtual_children and m.group(1) not in resources:
                    changed = True
                    for child in virtual_children[m.group(1)]:
                        ref = f"${{resources.{child}}}"
                        if ref not in expanded:
                            expanded.append(ref)
                elif dep not in expanded:
                    expanded.append(dep)
            if changed:
                _r.resource_options.depends_on = expanded

    @staticmethod
    def _order_workspace_files_creation(resources: dict) -> None:
        """Add dependencies so that each new workspace folder is created by a
        single file. The Databricks provider creates the parent folder of a
        workspace file or notebook when it doesn't exist, but concurrent
        creations in the same new folder race and some fail with `The parent
        folder ... does not exist` (#686).

        Files of a folder depend on the folder's first file. The first file
        of a folder depends on the first file of its closest parent folder
        with files, or of the previous folder with the same parent, so that
        new parent folders shared by sibling folders are also created once.
        Dependencies that would create a cycle are skipped."""
        pattern = re.compile(r"\$\{resources\.([^}.]+)")
        graph = nx.DiGraph()
        for name, _r in resources.items():
            graph.add_node(name)
            for dep in _r.resource_options.depends_on:
                m = pattern.search(dep)
                if m:
                    graph.add_edge(name, m.group(1))

        folders = {}
        for name in sorted(resources):
            _r = resources[name]
            if _r.lookup_existing or _r.terraform_resource_type not in (
                "databricks_workspace_file",
                "databricks_notebook",
            ):
                continue
            path = _r.path
            if not path or not path.startswith("/") or "${" in path:
                continue
            folders.setdefault(PurePosixPath(path).parent.as_posix(), []).append(name)

        def _add_dependency(name, upstream):
            if nx.has_path(graph, upstream, name):
                return
            ref = f"${{resources.{upstream}}}"
            do = resources[name].resource_options.depends_on
            if ref not in do:
                resources[name].resource_options.depends_on = do + [ref]
            graph.add_edge(name, upstream)

        first_files = {}
        last_first_files = {}
        for folder in sorted(folders):
            names = folders[folder]
            # A file depending on another file of the folder can't come first
            first = next(
                (n for n in names if nx.descendants(graph, n).isdisjoint(names)),
                names[0],
            )
            parent = next(
                (
                    p.as_posix()
                    for p in PurePosixPath(folder).parents
                    if p.as_posix() in folders
                ),
                None,
            )
            upstream = last_first_files.get(parent, first_files.get(parent))
            if upstream:
                _add_dependency(first, upstream)
            first_files[folder] = first
            last_first_files[parent] = first
            for name in names:
                if name != first:
                    _add_dependency(name, first)

    @staticmethod
    def _check_depends_on(
        resources: dict, providers: dict, virtual_children: dict = None
    ) -> None:
        """Warn when a depends_on entry references a ${resources.X} name that
        does not exist in the stack, catching typos before Terraform apply."""
        known = set(resources) | set(providers) | set(virtual_children or {})
        pattern = re.compile(r"\$\{resources\.([^}.]+)")
        for _r in resources.values():
            for dep in _r.resource_options.depends_on:
                m = pattern.search(dep)
                if m and m.group(1) not in known:
                    logger.warning(
                        f"Resource '{_r.resource_options.name}' has depends_on "
                        f"entry '{dep}' that references unknown resource '{m.group(1)}'."
                    )

    # ----------------------------------------------------------------------- #
    # Terraform Methods                                                       #
    # ----------------------------------------------------------------------- #

    def to_terraform(self, env_name: str | None = None, vars: dict = None):
        """
        Create a terraform stack for a given environment `env`.

        Parameters
        ----------
        env_name:
            Target environment. If `None`, used default stack values only.
        vars:
            Additional variables that override stack and environment variables.

        Returns
        -------
        : TerraformStack
            Terraform-specific stack definition
        """
        from laktory.models.stacks.terraformstack import TerraformStack

        env, (_resolved_provider, _resolved_wc, _resolved_username) = (
            self._get_resolved_env(env_name, vars=vars)
        )
        env.build(env_name=None, inject_vars=False)

        # Providers
        providers = {}
        for r in env.resources._get_all(providers_only=True).values():
            for _r in r.core_resources:
                rname = _r.resource_name
                providers[rname] = _r

        # Resources
        resources = {}
        virtual_children = {}
        for r in env.resources._get_all(providers_excluded=True).values():
            for _r in r.core_resources:
                resources[_r.resource_name] = _r
            # Virtual resources (e.g. WorkspaceTree, Pipeline) emit no Terraform
            # block of their own; keep track of the concrete children they expand
            # into so dependencies on them can be resolved.
            if not r.self_as_core_resources:
                virtual_children[r.resource_name] = [
                    _r.resource_name for _r in r.core_resources
                ]

        # A `depends_on` reference to a virtual resource means a dependency on all
        # the resources it generates. Expand those references before they reach
        # Terraform, which has no block to point at otherwise.
        if virtual_children:
            self._expand_virtual_depends_on(resources, virtual_children)

        self._order_workspace_files_creation(resources)

        self._check_depends_on(resources, providers, virtual_children)

        # Auto-configure Databricks workspace state backend when
        # backend.databricks_workspace is set.
        ws_backend = None
        if env.terraform.backend and "databricks_workspace" in env.terraform.backend:
            ws_backend = env.terraform.backend.pop("databricks_workspace")
            if not env.terraform.backend:
                env.terraform.backend = None
            if ws_backend is False:
                ws_backend = None

        if ws_backend is not None:
            if env.terraform.backend:
                logger.warning(
                    "'databricks_workspace' is set alongside other backend keys; "
                    "the other keys take precedence and databricks_workspace is ignored."
                )
            else:
                # Reuse the provider/username `_resolve_workspace_root()` already
                # resolved above (if `workspace_root: "user_root"` was set),
                # rather than making a second, redundant `current_user.me()`
                # API call.
                if _resolved_provider is not None:
                    db_provider, wc, username = (
                        _resolved_provider,
                        _resolved_wc,
                        _resolved_username,
                    )
                else:
                    db_provider, wc, user = _resolve_databricks_provider_and_user(env)
                    username = user.user_name if user is not None else None
                if db_provider is None:
                    raise ValueError(
                        "backend.databricks_workspace requires a DatabricksProvider in the stack."
                    )
                host = (db_provider.host or wc.config.host or "").rstrip("/")
                if not host:
                    raise ValueError(
                        "Could not resolve Databricks host for backend.databricks_workspace. "
                        "Set 'host' explicitly in the DatabricksProvider or ensure the profile "
                        "in ~/.databrickscfg includes a host."
                    )

                # The Terraform HTTP backend uses Basic auth (Authorization:
                # Basic base64("token:{password}")). Databricks accepts this
                # for PAT tokens but NOT for Azure AD / OAuth tokens, which
                # require Bearer auth. When no PAT is configured, create a
                # Databricks PAT via the Tokens API and cache it on disk so the
                # backend configuration stays stable across laktory init / deploy
                # invocations. The cache is scoped to CACHE_ROOT (next to
                # stack.tf.json) and must be kept out of source control.
                if db_provider.token:
                    token = db_provider.token
                else:
                    from laktory.constants import CACHE_ROOT

                    cache_path = os.path.join(CACHE_ROOT, ".terraform", _WS_TOKEN_CACHE)
                    try:
                        token = _get_cached_ws_token(wc, cache_path)
                    except Exception as exc:
                        raise ValueError(
                            "backend.databricks_workspace: could not create or "
                            "retrieve a Databricks PAT token for the Terraform "
                            "HTTP backend. This is required when using service "
                            "principal authentication because Azure AD tokens are "
                            "not accepted via Basic auth. Ensure the service "
                            "principal has permission to create tokens (workspace "
                            "Admin Console > Settings > Advanced > 'Allow service "
                            "principals to use personal access tokens'), or set an "
                            "explicit 'token' in your DatabricksProvider. "
                            f"Original error: {exc}"
                        ) from exc

                if ws_backend is not True:
                    raise ValueError(
                        "backend.databricks_workspace must be set to `true`. "
                        "To use a fully custom backend, configure the `http` backend directly."
                    )

                state_path = (
                    f"{_user_workspace_root(username, env.name, env_name)}"
                    "state/terraform.tfstate"
                )
                ws_parent = state_path.rsplit("/", 1)[0]
                wc.workspace.mkdirs(path=ws_parent)

                url = f"{host}/api/2.0/workspace-files{state_path}"
                env.terraform.backend = {
                    "http": {
                        "address": url,
                        "username": "token",
                        "password": token,
                        "retry_wait_min": "5",
                    }
                }

        # Update terraform
        return TerraformStack(
            terraform={"backend": env.terraform.backend},
            providers=providers,
            resources=resources,
        )
