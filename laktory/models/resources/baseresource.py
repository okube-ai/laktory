import re
from typing import Any
from typing import Literal
from typing import get_args
from typing import get_origin

from pydantic import BaseModel as _BaseModel
from pydantic import Field
from pydantic import model_validator

from laktory._deprecation import rename_deprecated_field
from laktory.models.basemodel import BaseModel
from laktory.models.basemodel import ModelMetaclass


def to_safe_name(name: str) -> str:
    """
    Resource default name constructed as
    - `{self.resource_type_id}-{self.resource_key}`
    - removing ${resources....} tags
    - preserving ${vars....} tags
    - Replacing special characters with - to avoid conflicts with resource properties
    """
    name = name.removesuffix("-")

    # ${resources.x.property} -> x
    pattern = r"\$\{resources\.(.*?)\.(.*?)\}"
    name = re.sub(pattern, r"\1", name)

    # Preserve ${vars...} tags
    pattern_vars = r"\$\{vars\.[^}]+\}"
    preserved_vars = re.findall(pattern_vars, name)

    # Temporarily replace preserved vars with placeholders
    for i, var in enumerate(preserved_vars):
        placeholder = f"__VAR_PLACEHOLDER_{i}__"
        name = name.replace(var, placeholder)

    # Replace special characters
    chars = [".", "@", "{", "}", "[", "]", "$", "|", "\\", "/", " "]
    for c in chars:
        name = name.replace(c, "-")

    # Restore preserved ${vars...} tags
    for i, var in enumerate(preserved_vars):
        placeholder = f"__VAR_PLACEHOLDER_{i}__"
        name = name.replace(placeholder, var)

    # Remove duplicate dashes
    while "--" in name:
        name = name.replace("--", "-")

    # Remove trailing dashes
    name = name.removeprefix("-")

    # Remove leading dashes
    name = name.removesuffix("-")

    return name


class ResourceOptions(BaseModel):
    """
    Resource options for deployment.
    """

    name: str = Field(
        None,
        description="""
        Logical name of the resource within the stack. Used by the IaC backend to track the
        resource across deployments, and as the key for cross-referencing this resource from
        other resources or YAML configs via `${resources.<name>.<property>}` (e.g.,
        `${resources.catalog-dev.id}`).

        If `None`, the name is auto-generated as `{type_id}-{resource_key}` where:
        - `type_id` is the class name in kebab-case (e.g., `Catalog` → `catalog`, `SecretScope` → `secret-scope`)
        - `resource_key` is the resource `name` property with special characters replaced by `-`

        Examples of auto-generated names:
        - `Catalog(name="dev")` → `catalog-dev`
        - `Schema(name="finance", catalog_name="dev")` → `schema-dev-finance`
        - `Table(name="slv_stock_prices", catalog_name="dev", schema_name="finance")` → `table-dev-finance-slv_stock_prices`

        Set this explicitly to pin the resource address and prevent destroy-and-recreate when the
        resource `name` property changes. The value must start with a letter and contain only
        letters, digits, hyphens, underscores, or `${vars.*}` placeholders.
        """,
    )
    is_enabled: bool = Field(
        True,
        description="""
        If `False`, resource is not passed to the IaC backend and is not deployed. May be used for deploying resources
        to specific stack environments only or for disabling resources when debugging.
        """,
    )
    depends_on: list[str] = Field(
        [],
        description="Explicit list of resource dependencies.",
    )
    provider: str = Field(
        None,
        description="Explicit declaration of resource provider.",
    )
    ignore_changes: list[str] = Field(
        None,
        description="Declare that changes to certain properties should be ignored during a diff.",
    )
    import_: str = Field(
        None, description="Bring an existing cloud resource into Laktory management."
    )
    moved_from: str = Field(
        None,
        description="Declare that a resource was moved from another address.",
    )

    @property
    def terraform_options(self) -> list[str]:
        return [
            "depends_on",
            "provider",
            "ignore_changes",
            "moved_from",
            "import_",
        ]


class ResourceLookup(BaseModel):
    pass


class BaseResource(_BaseModel, metaclass=ModelMetaclass):
    """
    Parent class for all Laktory models deployable as one or multiple cloud
    core resources. This `BaseResource` class is derived from
    `pydantic.BaseModel`.
    """

    __doc_hide_base__ = True  # hide this class's fields and methods from child docs

    resource_options: ResourceOptions = Field(
        ResourceOptions(),
        exclude=True,
        description="Deployed resource options (name, provider, enabled flag, dependencies, etc.).",
    )
    lookup_existing: ResourceLookup = Field(
        None,
        exclude=True,
        frozen=False,
        description="Import a pre-existing resource instead of creating a new one. The resource becomes available for cross-referencing (`${resources.<name>.<property>}`) and child resource deployment (grants, schemas, etc.); its own field values are not written to the existing resource.",
    )
    _core_resources: list[Any] = None

    @model_validator(mode="before")
    @classmethod
    def resource_options_compat(cls, data: Any) -> Any:
        """Backward compatibility for `options` field."""
        if not isinstance(data, dict):
            return data

        # options → resource_options (only when no native Terraform "options" field exists)
        if "options" not in cls.model_fields:
            data = rename_deprecated_field(
                data,
                "options",
                "resource_options",
                since="0.11.1",
                removed_in="1.0.0",
                model=f"{cls.__name__} '{data['name']}'"
                if isinstance(data, dict) and isinstance(data.get("name"), str)
                else cls.__name__,
            )

        return data

    @classmethod
    def _apply_lookup_placeholders(cls, data: dict) -> dict:
        for fname, f in cls.model_fields.items():
            if fname in data or not f.is_required():
                continue
            # Since all field type hints include `var`, we need to isolate
            # the intended type hint
            ann = get_args(f.annotation)[0]
            origin = get_origin(ann)
            args = get_args(ann)
            if ann == str:  # noqa: E721
                data[fname] = ""
            elif origin == Literal:
                data[fname] = args[0]
            elif str(f.annotation).startswith("list"):
                data[fname] = []
        for k, v in cls.lookup_defaults().items():
            if k not in data:
                data[k] = v
        return data

    @model_validator(mode="before")
    @classmethod
    def base_lookup(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        if not data.get("lookup_existing"):
            return data
        return cls._apply_lookup_placeholders(data)

    @classmethod
    def lookup(
        cls, lookup_existing: "ResourceLookup | dict", **kwargs
    ) -> "BaseResource":
        """
        Create an instance that references an existing resource without managing it.

        Required fields are filled with placeholder values so Pydantic validation
        passes - only `lookup_existing` is used at deploy time. Prefer this over
        passing `lookup_existing` directly to the constructor to make the intent
        explicit.
        """
        data = {"lookup_existing": lookup_existing, **kwargs}
        return cls.model_validate(cls._apply_lookup_placeholders(data))

    @model_validator(mode="after")
    def grants_validator(self) -> Any:
        grant = getattr(self, "grant", None)
        grants = getattr(self, "grants", None)
        if grants and grant:
            raise ValueError(
                "`grants` and `grant` are mutually exclusive. Only set one of them."
            )
        return self

    @classmethod
    def lookup_defaults(cls) -> dict:
        return {}

    @property
    def resource_name(self) -> str:
        """
        Logical name of the resource within the stack - auto-generated as
        `{resource_type_id}-{resource_safe_key}` unless overridden via
        `resource_options.name`. Used as the IaC state address and as the key
        for `${resources.<name>.<property>}` cross-references.
        """
        if self.resource_options.name:
            name = self.resource_options.name
        else:
            name = self.resource_safe_key
            if name == "":
                name = self.resource_type_id
            elif not self._resource_safe_key_has_type_id:
                name = f"{self.resource_type_id}-{name}"
            else:
                pass

        pattern = re.compile(
            r"^[a-zA-Z][a-zA-Z0-9-_]*(\$\{vars\.[a-zA-Z0-9_]+\}[a-zA-Z0-9-_]*)*$"
        )

        if not pattern.match(name):
            raise ValueError(
                f"Resource name `{name}` is invalid. A name must start with a letter or underscore, "
                "may contain only letters, digits, underscores, dashes or a variable (`${vars.some_var}`)."
            )

        return name

    # ----------------------------------------------------------------------- #
    # Methods                                                                 #
    # ----------------------------------------------------------------------- #

    def get_grants_additional_resources(self, object, options=None):
        from laktory.models.resources.databricks.grant import Grant
        from laktory.models.resources.databricks.grants import Grants

        resources = []
        if options is None:
            options = {}

        if self.grants:
            resources += Grants(
                resource_options={"name": f"grants-{self.resource_name}", **options},
                grants=[
                    {"principal": g.principal, "privileges": g.privileges}
                    for g in self.grants
                ],
                **object,
            ).core_resources

        if self.grant:
            grant = self.grant
            if not isinstance(grant, list):
                grant = [grant]
            for g in grant:
                sanitized_principal = re.sub(
                    r"[_-]+",
                    "-",
                    re.sub(r"[^a-zA-Z0-9_-]", "-", re.sub(r"[ ()]", "_", g.principal)),
                ).strip("-")
                resources += Grant(
                    resource_options={
                        "name": f"grant-{self.resource_name}-{sanitized_principal}",
                        **options,
                    },
                    principal=g.principal,
                    privileges=g.privileges,
                    **object,
                ).core_resources

        return resources

    # ----------------------------------------------------------------------- #
    # Properties                                                              #
    # ----------------------------------------------------------------------- #

    @property
    def resource_type_id(self) -> str:
        """
        Resource type id used to build default resource name. Equivalent to
        class name converted to kebab case. e.g.: SecretScope -> secret-scope
        """
        _id = type(self).__name__
        _id = re.sub(
            r"(?<!^)(?=[A-Z])", "-", _id
        ).lower()  # Convert CamelCase to kebab-case
        return _id

    @property
    def resource_key(self) -> str:
        """
        Resource key used to build default resource name. Equivalent to
        name properties if available. Otherwise, empty string.
        """
        return getattr(self, "name", "")

    @property
    def resource_safe_key(self) -> str:
        if self.resource_key is None:
            return ""
        return to_safe_name(self.resource_key)

    @property
    def _resource_safe_key_has_type_id(self) -> bool:
        """
        If `True`, the default resource name skips the `{resource_type_id}-`
        prefix. Matches the type id anywhere in the key (e.g. a notebook under
        `/notebooks/`): kept as is, since changing it would rename the state
        address of already deployed resources.
        """
        return self.resource_type_id in self.resource_safe_key

    @property
    def self_as_core_resources(self):
        """Flag set to `True` if self must be included in core resources"""
        return True

    @property
    def additional_core_resources(self):
        return []

    @property
    def core_resources(self):
        """
        List of core resources to be deployed with this laktory model:
        - class instance (self)
        """
        if self._core_resources is None:
            # Add self
            self._core_resources = []
            if self.self_as_core_resources and self.resource_options.is_enabled:
                self._core_resources += [self]

            # Add additional
            def get_additional_resources(r):
                resources = []

                provider = r.resource_options.provider
                k0 = f"${{resources.{r.resource_name}}}"

                for _r in r.additional_core_resources:
                    if not (
                        r.resource_options.is_enabled and _r.resource_options.is_enabled
                    ):
                        continue

                    _options_updated = False
                    if provider:
                        if _r.resource_options.provider is None:
                            _options_updated = True
                            _r.resource_options.provider = provider

                    do = _r.resource_options.depends_on
                    l0 = len(do)
                    if r.self_as_core_resources:
                        if k0 not in do:
                            do += [k0]
                    else:
                        # A virtual parent emits no core resource of its own, so
                        # its children can't depend on it (there is no `k0` to
                        # reference). Instead, they must inherit the parent's own
                        # upstream dependencies directly.
                        for dep in r.resource_options.depends_on:
                            if dep not in do:
                                do += [dep]
                    _r.resource_options.depends_on = do
                    l1 = len(do)
                    if l1 != l0:
                        _options_updated = True

                    # This is to ensure resource_options is flagged as set and part of
                    # model_fields_set when injecting variables.
                    if _options_updated:
                        _r.resource_options = _r.resource_options

                    if _r.self_as_core_resources:
                        resources += [_r]

                    for __r in get_additional_resources(_r):
                        resources += [__r]

                return resources

            self._core_resources += get_additional_resources(self)

        return self._core_resources
