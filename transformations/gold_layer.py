### IMPORTING FUNCTIONS

from pyspark.sql.functions import *
from pyspark.sql.types import *

#### EXPECTATIONS

expectations_coaches = {

                "rule1": "code IS NOT NULL",
                "rule2": "current IS TRUE"
}

expectations_events = {
    "rule1": "event IS NOT NULL"
    }

expectations_nocs = {
    "rule1": "code IS NOT NULL"
    }

## COACHES

@dlt.table(
    name = "src_coaches"
)

def src_coaches():

    df = spark.readStream.table("olympics_project.silver.coaches")
    return df

# @dlt.view

# def view_coaches():

#     df = spark.readStream.format("LIVE.src_coaches")
#     return df

@dlt.table

@dlt.expect_all_or_drop(expectations_coaches)

def coaches():

    df = spark.readStream.table("LIVE.src_coaches")
    return df


### NOCS

import dlt

@dlt.table(
    name = "src_nocs"
)

def src_nocs():

    df = spark.readStream.table("olympics_project.silver.nocs_ext")
    return df

@dlt.table()

@dlt.expect_all_or_drop(expectations_nocs)

def nocs():

    df = spark.readStream.table("LIVE.src_nocs")
    return df

### EVENTS

import dlt

@dlt.table(
    name = "src_events"
)

def src_events():

    df = spark.readStream.table("olympics_project.silver.events")
    return df

@dlt.table()

@dlt.expect_all_or_drop(expectations_events)

def events():

    df = spark.readStream.table("LIVE.src_events")
    return df

### CDC

@dlt.view

def src_athelets():

    df = spark.readStream.table("olympics_project.silver.atheletes")
    return df

dlt.create_streaming_table("atheletes")

dlt.apply_changes(
  target = "atheletes",
  source = "src_athelets",
  keys = ["athelete_id"],
  sequence_by = col("height"),
  stored_as_scd_type = 1
)
















































