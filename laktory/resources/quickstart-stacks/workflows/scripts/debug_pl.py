from databricks.connect import DatabricksSession

import laktory as lk

# TODO: import any custom modules that register Narwhals namespace(s)

# --------------------------------------------------------------------------- #
# Setup                                                                       #
# --------------------------------------------------------------------------- #

stack_filepath = "../stack.yaml"

# TODO: set runtime_root to match your stack's volume path, e.g.:
# lk.settings.runtime_root = "/Volumes/<catalog>/default/laktory/runtime/"

# Get Remote Spark Session
# TODO: use your own profile
# https://docs.databricks.com/aws/en/dev-tools/databricks-connect/cluster-config
spark = DatabricksSession.builder.profile("default").getOrCreate()

node_name = "brz_stock_prices"

# --------------------------------------------------------------------------- #
# Get Pipeline                                                                #
# --------------------------------------------------------------------------- #


with open(stack_filepath, "r", encoding="utf-8-sig") as fp:
    stack = lk.models.Stack.model_validate_yaml(fp)

pl = stack.get_env("dev").resources.pipelines["pl-stocks-job"]

# --------------------------------------------------------------------------- #
# Execute Pipeline                                                            #
# --------------------------------------------------------------------------- #

pl.execute(write_sinks=False, selects=node_name)

# --------------------------------------------------------------------------- #
# Display Results                                                             #
# --------------------------------------------------------------------------- #

df = pl.nodes_dict[node_name].output_df
df.laktory.display()
