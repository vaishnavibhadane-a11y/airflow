 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Bundles
#######

Dag bundles allow Airflow to load Dags from external sources. For a general overview see
:doc:`apache-airflow:administration-and-deployment/dag-bundles`.

GCSDagBundle
============

Use the :class:`~airflow.providers.google.cloud.bundles.gcs.GCSDagBundle` to configure a GCS bundle in your Airflow's
``[dag_processor] dag_bundle_config_list``.

Example of using the GCSDagBundle:

**JSON format example**:

.. code-block:: bash

    export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[
      {
        "name": "my-gcs-dags",
        "classpath": "airflow.providers.google.cloud.bundles.gcs.GCSDagBundle",
        "kwargs": {
          "gcp_conn_id": "google_cloud_default",
          "bucket_name": "my-airflow-bucket",
          "prefix": "dags/",
          "refresh_interval": 60
        }
      }
    ]'

Archive staging
---------------

For bundles with many small files, you can publish a complete ``.tar.gz`` archive and configure
``archive_key`` alongside a fallback ``prefix``. Airflow checks the archive ETag on refresh and only downloads
and extracts it when that value changes. The extracted archive replaces the local bundle atomically.

If archive staging fails, Airflow logs the failure and synchronises individual files from
``prefix``. An empty prefix retains its existing meaning: the bucket root. Publish both
sources from the same deployment and keep the archive outside the fallback prefix.

Atomic archive publication uses Linux directory exchange. If the operating system or
filesystem does not support it, Airflow falls back to prefix synchronisation. Prefix
synchronisation retains its existing per-file update behavior. Atomic publication does
not pin a running task to a bundle version across multiple file reads.

.. code-block:: bash

    export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[
      {
        "name": "my-gcs-dags",
        "classpath": "airflow.providers.google.cloud.bundles.gcs.GCSDagBundle",
        "kwargs": {
          "gcp_conn_id": "google_cloud_default",
          "bucket_name": "my-airflow-bucket",
          "archive_key": "bundles/dags.tar.gz",
          "prefix": "dags/",
          "refresh_interval": 60
        }
      }
    ]'
