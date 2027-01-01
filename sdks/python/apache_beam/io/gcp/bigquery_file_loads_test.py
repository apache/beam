#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Unit tests for BigQuery file loads utilities."""

# pytype: skip-file

import contextlib
import logging
import os
import secrets
import time
import unittest
from unittest.mock import Mock
from unittest.mock import call

import mock
import pytest
from hamcrest.core import assert_that as hamcrest_assert
from hamcrest.core.core.allof import all_of
from hamcrest.core.core.is_ import is_
from parameterized import param
from parameterized import parameterized

import apache_beam as beam
from apache_beam.io.filebasedsink_test import _TestCaseWithTempDirCleanUp
from apache_beam.io.gcp import bigquery
from apache_beam.io.gcp import bigquery_file_loads as bqfl
from apache_beam.io.gcp import bigquery_tools
from apache_beam.io.gcp.bigquery import BigQueryDisposition
from apache_beam.io.gcp.bigquery_tools import BigQueryWrapper
from apache_beam.io.gcp.internal.clients import bigquery as bigquery_api
from apache_beam.io.gcp.tests.bigquery_matcher import BigqueryFullResultMatcher
from apache_beam.io.gcp.tests.bigquery_matcher import BigqueryFullResultStreamingMatcher
from apache_beam.metrics.metric import Lineage
from apache_beam.metrics.metric import MetricsFilter
from apache_beam.options import value_provider as vp
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options import StandardOptions
from apache_beam.runners.dataflow.test_dataflow_runner import TestDataflowRunner
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms import combiners
from apache_beam.transforms.window import TimestampedValue
from apache_beam.typehints.typehints import Tuple
from apache_beam.utils import timestamp

try:
  from apitools.base.py.exceptions import HttpError
except ImportError:
  raise unittest.SkipTest('GCP dependencies are not installed')

_LOGGER = logging.getLogger(__name__)

_DESTINATION_ELEMENT_PAIRS = [
    # DESTINATION 1
    ('project1:dataset1.table1', {
        'name': 'beam', 'language': 'py'
    }),
    ('project1:dataset1.table1', {
        'name': 'beam', 'language': 'java'
    }),
    ('project1:dataset1.table1', {
        'name': 'beam', 'language': 'go'
    }),
    ('project1:dataset1.table1', {
        'name': 'flink', 'language': 'java'
    }),
    ('project1:dataset1.table1', {
        'name': 'flink', 'language': 'scala'
    }),

    # DESTINATION 3
    ('project1:dataset1.table3', {
        'name': 'spark', 'language': 'scala'
    }),

    # DESTINATION 1
    ('project1:dataset1.table1', {
        'name': 'spark', 'language': 'py'
    }),
    ('project1:dataset1.table1', {
        'name': 'spark', 'language': 'scala'
    }),

    # DESTINATION 2
    ('project1:dataset1.table2', {
        'name': 'beam', 'foundation': 'apache'
    }),
    ('project1:dataset1.table2', {
        'name': 'flink', 'foundation': 'apache'
    }),
    ('project1:dataset1.table2', {
        'name': 'spark', 'foundation': 'apache'
    }),
]

_DISTINCT_DESTINATIONS = list({elm[0] for elm in _DESTINATION_ELEMENT_PAIRS})

_ELEMENTS = [elm[1] for elm in _DESTINATION_ELEMENT_PAIRS]

_VALID_AUTO_LOAD_PREFIX = (
    'beam_bq_job_LOAD_AUTOMATIC_JOB_NAME_LOAD_STEP_' + 'a' * 32)
_VALID_AUTO_LOAD_JOB_ID = (
    _VALID_AUTO_LOAD_PREFIX + '_' + 'b' * 32 + '_pane0_partition0')

_ELEMENTS_SCHEMA = bigquery.WriteToBigQuery.get_dict_table_schema(
    bigquery_api.TableSchema(
        fields=[
            bigquery_api.TableFieldSchema(
                name="name", type="STRING", mode="REQUIRED"),
            bigquery_api.TableFieldSchema(name="language", type="STRING"),
            bigquery_api.TableFieldSchema(name="foundation", type="STRING"),
        ]))


class TestWriteRecordsToFile(_TestCaseWithTempDirCleanUp):
  maxDiff = None

  def _consume_input(self, fn, checks=None):
    if checks is None:
      return

    with TestPipeline() as p:
      output_pcs = (
          p
          | beam.Create(_DESTINATION_ELEMENT_PAIRS, reshuffle=False)
          | beam.ParDo(fn, self.tmpdir).with_outputs(
              fn.WRITTEN_FILE_TAG, fn.UNWRITTEN_RECORD_TAG))

      checks(output_pcs)
      return output_pcs

  @parameterized.expand([
      param(file_format=bigquery_tools.FileFormat.AVRO),
      param(file_format=bigquery_tools.FileFormat.JSON),
      param(file_format=None),
  ])
  def test_files_created(self, file_format):
    """Test that the files are created and written."""

    fn = bqfl.WriteRecordsToFile(
        schema=_ELEMENTS_SCHEMA, file_format=file_format)
    self.tmpdir = self._new_tempdir()

    def check_files_created(output_pcs):
      dest_file_pc = output_pcs[bqfl.WriteRecordsToFile.WRITTEN_FILE_TAG]

      files = dest_file_pc | "GetFiles" >> beam.Map(lambda x: x[1][0])
      file_count = files | "CountFiles" >> combiners.Count.Globally()

      _ = files | "FilesExist" >> beam.Map(
          lambda x: hamcrest_assert(os.path.exists(x), is_(True)))
      assert_that(file_count, equal_to([3]), label='check file count')

      destinations = (
          dest_file_pc
          | "GetDests" >>
          beam.Map(lambda x: bigquery_tools.get_hashable_destination(x[0])))
      assert_that(
          destinations,
          equal_to(list(_DISTINCT_DESTINATIONS)),
          label='check destinations ')

    self._consume_input(fn, check_files_created)

  def test_many_files(self):
    """Forces records to be written to many files.

    For each destination multiple files are necessary. This is because the max
    file length is very small, so only a couple records fit in each file.
    """

    fn = bqfl.WriteRecordsToFile(schema=_ELEMENTS_SCHEMA, max_file_size=50)
    self.tmpdir = self._new_tempdir()

    def check_many_files(output_pcs):
      dest_file_pc = output_pcs[bqfl.WriteRecordsToFile.WRITTEN_FILE_TAG]

      files_per_dest = (
          dest_file_pc
          | beam.Map(lambda x: x).with_output_types(
              beam.typehints.KV[str, Tuple[str, int]])
          | combiners.Count.PerKey())
      files_per_dest = (
          files_per_dest
          | "GetDests" >> beam.Map(
              lambda x: (bigquery_tools.get_hashable_destination(x[0]), x[1])))
      assert_that(
          files_per_dest,
          equal_to([('project1:dataset1.table1', 4),
                    ('project1:dataset1.table2', 2),
                    ('project1:dataset1.table3', 1)]))

      # Check that the files exist
      _ = dest_file_pc | beam.Map(lambda x: x[1][0]) | beam.Map(
          lambda x: hamcrest_assert(os.path.exists(x), is_(True)))

    self._consume_input(fn, check_many_files)

  @parameterized.expand([
      param(file_format=bigquery_tools.FileFormat.AVRO),
      param(file_format=bigquery_tools.FileFormat.JSON),
  ])
  def test_records_are_spilled(self, file_format):
    """Forces records to be written to many files.

    For each destination multiple files are necessary, and at most two files
    can be created. This forces records to be spilled to the next stage of
    processing.
    """

    fn = bqfl.WriteRecordsToFile(
        schema=_ELEMENTS_SCHEMA,
        max_files_per_bundle=2,
        file_format=file_format)
    self.tmpdir = self._new_tempdir()

    def check_many_files(output_pcs):
      dest_file_pc = output_pcs[bqfl.WriteRecordsToFile.WRITTEN_FILE_TAG]
      spilled_records_pc = output_pcs[
          bqfl.WriteRecordsToFile.UNWRITTEN_RECORD_TAG]

      spilled_records_count = (spilled_records_pc | combiners.Count.Globally())
      assert_that(spilled_records_count, equal_to([3]), label='spilled count')

      files_per_dest = (
          dest_file_pc
          | beam.Map(lambda x: x).with_output_types(
              beam.typehints.KV[str, Tuple[str, int]])
          | combiners.Count.PerKey())
      files_per_dest = (
          files_per_dest
          | "GetDests" >> beam.Map(
              lambda x: (bigquery_tools.get_hashable_destination(x[0]), x[1])))

      # Only table1 and table3 get files. table2 records get spilled.
      assert_that(
          files_per_dest,
          equal_to([('project1:dataset1.table1', 1),
                    ('project1:dataset1.table3', 1)]),
          label='file count')

      # Check that the files exist
      _ = dest_file_pc | beam.Map(lambda x: x[1][0]) | beam.Map(
          lambda x: hamcrest_assert(os.path.exists(x), is_(True)))

    self._consume_input(fn, check_many_files)


class TestWriteGroupedRecordsToFile(_TestCaseWithTempDirCleanUp):
  def _consume_input(self, fn, input, checks):
    if checks is None:
      return

    with TestPipeline() as p:
      res = (
          p
          | beam.Create(input)
          | beam.GroupByKey()
          | beam.ParDo(fn, self.tmpdir))

      checks(res)
      return res

  @parameterized.expand([
      param(file_format=bigquery_tools.FileFormat.AVRO),
      param(file_format=bigquery_tools.FileFormat.JSON),
      param(file_format=None),
  ])
  def test_files_are_created(self, file_format):
    """Test that the files are created and written."""

    fn = bqfl.WriteGroupedRecordsToFile(
        schema=_ELEMENTS_SCHEMA, file_format=file_format)
    self.tmpdir = self._new_tempdir()

    def check_files_created(output_pc):
      files = output_pc | "GetFiles" >> beam.Map(lambda x: x[1][0])
      file_count = files | "CountFiles" >> combiners.Count.Globally()

      _ = files | "FilesExist" >> beam.Map(
          lambda x: hamcrest_assert(os.path.exists(x), is_(True)))
      assert_that(file_count, equal_to([3]), label='check file count')

      destinations = (
          output_pc
          | "GetDests" >>
          beam.Map(lambda x: bigquery_tools.get_hashable_destination(x[0])))
      assert_that(
          destinations,
          equal_to(list(_DISTINCT_DESTINATIONS)),
          label='check destinations ')

    self._consume_input(fn, _DESTINATION_ELEMENT_PAIRS, check_files_created)

  def test_multiple_files(self):
    """Forces records to be written to many files.

    For each destination multiple files are necessary. This is because the max
    file length is very small, so only a couple records fit in each file.
    """
    fn = bqfl.WriteGroupedRecordsToFile(
        schema=_ELEMENTS_SCHEMA, max_file_size=50)
    self.tmpdir = self._new_tempdir()

    def check_multiple_files(output_pc):
      files_per_dest = output_pc | combiners.Count.PerKey()
      files_per_dest = (
          files_per_dest
          | "GetDests" >> beam.Map(
              lambda x: (bigquery_tools.get_hashable_destination(x[0]), x[1])))
      assert_that(
          files_per_dest,
          equal_to([
              ('project1:dataset1.table1', 4),
              ('project1:dataset1.table2', 2),
              ('project1:dataset1.table3', 1),
          ]))

      # Check that the files exist
      _ = output_pc | beam.Map(lambda x: x[1][0]) | beam.Map(os.path.exists)

    self._consume_input(fn, _DESTINATION_ELEMENT_PAIRS, check_multiple_files)


class TestPartitionFiles(unittest.TestCase):

  _ELEMENTS = [(
      'destination0', [('file0', 50), ('file1', 50), ('file2', 50),
                       ('file3', 50)]),
               ('destination1', [('file0', 50), ('file1', 50)])]

  def test_partition(self):
    partition = bqfl.PartitionFiles.Partition(1000, 1)
    self.assertEqual(partition.can_accept(50), True)
    self.assertEqual(partition.can_accept(2000), False)
    self.assertEqual(partition.can_accept(1000), True)

    partition.add('file1', 50)
    self.assertEqual(partition.files, ['file1'])
    self.assertEqual(partition.size, 50)
    self.assertEqual(partition.can_accept(50), False)
    self.assertEqual(partition.can_accept(0), False)

  def test_partition_files_dofn_file_split(self):
    """Force partitions to split based on max_files"""
    multiple_partitions_result = [('destination0', (0, ['file0', 'file1'])),
                                  ('destination0', (1, ['file2', 'file3']))]
    single_partition_result = [('destination1', (0, ['file0', 'file1']))]
    with TestPipeline() as p:
      destination_file_pairs = p | beam.Create(self._ELEMENTS, reshuffle=False)
      partitioned_files = (
          destination_file_pairs
          | beam.ParDo(bqfl.PartitionFiles(1000, 2)).with_outputs(
              bqfl.PartitionFiles.MULTIPLE_PARTITIONS_TAG,
              bqfl.PartitionFiles.SINGLE_PARTITION_TAG))
      multiple_partitions = partitioned_files[bqfl.PartitionFiles\
                                              .MULTIPLE_PARTITIONS_TAG]
      single_partition = partitioned_files[bqfl.PartitionFiles\
                                           .SINGLE_PARTITION_TAG]

      assert_that(
          multiple_partitions,
          equal_to(multiple_partitions_result),
          label='CheckMultiplePartitions')
      assert_that(
          single_partition,
          equal_to(single_partition_result),
          label='CheckSinglePartition')

  def test_partition_files_dofn_size_split(self):
    """Force partitions to split based on max_partition_size"""
    multiple_partitions_result = [
        ('destination0', (0, ['file0', 'file1',
                              'file2'])), ('destination0', (1, ['file3']))
    ]
    single_partition_result = [('destination1', (0, ['file0', 'file1']))]
    with TestPipeline() as p:
      destination_file_pairs = p | beam.Create(self._ELEMENTS, reshuffle=False)
      partitioned_files = (
          destination_file_pairs
          | beam.ParDo(bqfl.PartitionFiles(150, 10)).with_outputs(
              bqfl.PartitionFiles.MULTIPLE_PARTITIONS_TAG,
              bqfl.PartitionFiles.SINGLE_PARTITION_TAG))
      multiple_partitions = partitioned_files[bqfl.PartitionFiles\
                                              .MULTIPLE_PARTITIONS_TAG]
      single_partition = partitioned_files[bqfl.PartitionFiles\
                                           .SINGLE_PARTITION_TAG]

      assert_that(
          multiple_partitions,
          equal_to(multiple_partitions_result),
          label='CheckMultiplePartitions')
      assert_that(
          single_partition,
          equal_to(single_partition_result),
          label='CheckSinglePartition')


class TestBigQueryFileLoads(_TestCaseWithTempDirCleanUp):
  @parameterized.expand([
      ('load', None, None, {'load'}),
      ('copy', 80, None, {'load', 'copy'}),
      (
          'schema_update',
          80, ['ALLOW_FIELD_ADDITION'], {'load', 'copy', 'schema_update'}),
  ])
  @mock.patch.object(BigQueryWrapper, '_bigquery_client')
  def test_bigquery_job_labels(
      self,
      unused_name,
      max_partition_size,
      schema_update_options,
      expected_job_types,
      mock_client):
    jobs = {}

    def insert_job(request, upload=None):
      job = request.job
      job.status = bigquery_api.JobStatus(state='DONE')
      jobs[job.jobReference.jobId] = job
      return job

    client = mock_client.return_value
    client.jobs.Insert.side_effect = insert_job
    client.jobs.Get.side_effect = lambda request: jobs[request.jobId]
    client.tables.Get.return_value.schema = bigquery_api.TableSchema()

    with TestPipeline('FnApiRunner') as p:
      _ = p | beam.Create(_ELEMENTS) | bigquery.WriteToBigQuery(
          table='project:dataset.table',
          schema=_ELEMENTS_SCHEMA,
          method=bigquery.WriteToBigQuery.Method.FILE_LOADS,
          custom_gcs_temp_location=self._new_tempdir(),
          validate=False,
          max_file_size=45,
          max_partition_size=max_partition_size,
          schema_update_options=schema_update_options,
          bigquery_job_labels={'environment': 'test'})

    job_types = set()
    for job in jobs.values():
      config = job.configuration
      if config.copy:
        job_types.add('copy')
      else:
        job_types.add('load' if config.load.sourceUris else 'schema_update')
      labels = {p.key: p.value for p in config.labels.additionalProperties}
      self.assertEqual('test', labels['environment'])
      self.assertIn('step_name', labels)
    self.assertEqual(expected_job_types, job_types)

  @parameterized.expand([
      ('append', BigQueryDisposition.WRITE_APPEND),
      ('truncate', BigQueryDisposition.WRITE_TRUNCATE),
  ])
  def test_equivalent_destinations_keep_distinct_load_jobs(
      self, unused_name, write_disposition):
    destinations = [
        'project:dataset.table', 'dataset.table', 'project.dataset.table'
    ]
    files = ['gs://bucket/file%d' % i for i in range(len(destinations))]
    jobs = {}

    def insert_job(request, upload=None):
      job = request.job
      job_id = job.jobReference.jobId
      if job_id in jobs:
        raise HttpError({'status': '409'},
                        ('Already Exists: Job project:US.' + job_id).encode(),
                        '')
      job.status = bigquery_api.JobStatus(state='DONE')
      jobs[job_id] = job
      return job

    client = mock.Mock()
    client.jobs.Insert.side_effect = insert_job
    client.jobs.Get.side_effect = lambda request: jobs[request.jobId]
    schema = mock.Mock(return_value=_ELEMENTS_SCHEMA)
    parameters = mock.Mock(return_value={'timePartitioning': {'type': 'DAY'}})
    loader = bqfl.TriggerLoadJobs(
        project='project',
        schema=schema,
        temporary_tables=True,
        additional_bq_parameters=parameters,
        test_client=client)
    loader.start_bundle()

    # File grouping keeps these equivalent destination strings separate, so
    # each group has a partition zero containing different source files.
    partitions = [(destination, (0, [path]))
                  for destination, path in zip(destinations, files)]
    for partition in partitions:
      list(
          loader.process(
              partition, _VALID_AUTO_LOAD_PREFIX, pane_info=mock.Mock(index=0)))
    loaded = [result.value for result in loader.finish_bundle()]
    first_ids = [job.jobId for _, job in loaded]
    self.assertEqual(
        '%s_29b51c1b5b03c4804123fd20083029da_pane0_partition0' %
        _VALID_AUTO_LOAD_PREFIX,
        first_ids[0])

    # Replaying the same partitions must resolve to the same jobs, without
    # treating a different destination group's files as an already-run job.
    loader.start_bundle()
    for partition in partitions:
      list(
          loader.process(
              partition, _VALID_AUTO_LOAD_PREFIX, pane_info=mock.Mock(index=0)))
    replayed = [result.value for result in loader.finish_bundle()]
    self.assertEqual(first_ids, [job.jobId for _, job in replayed])
    self.assertEqual([call(dest) for dest in destinations] * 2,
                     schema.call_args_list)
    self.assertEqual([call(dest) for dest in destinations] * 2,
                     parameters.call_args_list)

    copier = bqfl.TriggerCopyJobs(
        project='project',
        write_disposition=write_disposition,
        test_client=client)
    copier.setup()
    copier.start_bundle()
    copier.process(replayed, 'copy')
    list(copier.finish_bundle())

    copy_jobs = [job for job in jobs.values() if job.configuration.copy]
    copied_files = [
        path for job in copy_jobs
        for path in jobs[job.configuration.copy.sourceTable.tableId].
        configuration.load.sourceUris
    ]
    self.assertCountEqual(files, copied_files)
    self.assertEqual(3, len(set(first_ids)))
    self.assertEqual(
        [write_disposition, 'WRITE_APPEND', 'WRITE_APPEND'],
        [job.configuration.copy.writeDisposition for job in copy_jobs])

  def test_trigger_load_jobs_with_empty_files(self):
    destination = "project:dataset.table"
    empty_files = []
    load_job_prefix = "test_prefix"

    with beam.Pipeline() as p:
      partitions = (
          p
          | beam.Create([(destination, empty_files)])
          | beam.ParDo(bqfl.PartitionFiles(1000, 10)).with_outputs(
              bqfl.PartitionFiles.MULTIPLE_PARTITIONS_TAG,
              bqfl.PartitionFiles.SINGLE_PARTITION_TAG))

      _ = (
          partitions[bqfl.PartitionFiles.SINGLE_PARTITION_TAG]
          | beam.ParDo(bqfl.TriggerLoadJobs(), load_job_prefix))

  def test_records_traverse_transform_with_mocks(self):
    destination = 'project1:dataset1.table1'

    job_reference = bigquery_api.JobReference()
    job_reference.projectId = 'project1'
    job_reference.jobId = 'job_name1'
    result_job = bigquery_api.Job()
    result_job.jobReference = job_reference

    mock_job = mock.Mock()
    mock_job.status.state = 'DONE'
    mock_job.status.errorResult = None
    mock_job.jobReference = job_reference

    bq_client = mock.Mock()
    bq_client.jobs.Get.return_value = mock_job

    bq_client.jobs.Insert.return_value = result_job

    transform = bqfl.BigQueryBatchFileLoads(
        destination,
        custom_gcs_temp_location=self._new_tempdir(),
        test_client=bq_client,
        validate=False,
        temp_file_format=bigquery_tools.FileFormat.JSON)

    # Need to test this with the FnApiRunner to avoid serializing mocks
    with TestPipeline('FnApiRunner') as p:
      outputs = p | beam.Create(_ELEMENTS) | transform

      dest_files = outputs[bqfl.BigQueryBatchFileLoads.DESTINATION_FILE_PAIRS]
      dest_job = outputs[bqfl.BigQueryBatchFileLoads.DESTINATION_JOBID_PAIRS]

      jobs = dest_job | "GetJobs" >> beam.Map(lambda x: x[1])

      files = dest_files | "GetFiles" >> beam.Map(lambda x: x[1][0])
      destinations = (
          dest_files
          | "GetDests" >> beam.Map(
              lambda x: (bigquery_tools.get_hashable_destination(x[0]), x[1]))
          | "GetUniques" >> combiners.Count.PerKey()
          | "GetFinalDests" >> beam.Keys())

      # All files exist
      _ = (
          files
          | beam.Map(lambda x: hamcrest_assert(os.path.exists(x), is_(True))))

      # One file per destination
      assert_that(
          files | combiners.Count.Globally(), equal_to([1]), label='CountFiles')

      assert_that(
          destinations, equal_to([destination]), label='CheckDestinations')

      assert_that(jobs, equal_to([job_reference]), label='CheckJobs')

  @parameterized.expand([
      param(compat_version=None),
      param(compat_version="2.64.0"),
  ])
  @mock.patch(
      'apache_beam.coders.coders._should_force_use_dill', return_value=True)
  def test_reshuffle_before_load(self, mock_force_dill, compat_version):
    destination = 'project1:dataset1.table1'

    job_reference = bigquery_api.JobReference()
    job_reference.projectId = 'project1'
    job_reference.jobId = 'job_name1'
    result_job = bigquery_api.Job()
    result_job.jobReference = job_reference

    mock_job = mock.Mock()
    mock_job.status.state = 'DONE'
    mock_job.status.errorResult = None
    mock_job.jobReference = job_reference

    bq_client = mock.Mock()
    bq_client.jobs.Get.return_value = mock_job

    bq_client.jobs.Insert.return_value = result_job

    transform = bqfl.BigQueryBatchFileLoads(
        destination,
        custom_gcs_temp_location=self._new_tempdir(),
        test_client=bq_client,
        validate=False,
        temp_file_format=bigquery_tools.FileFormat.JSON)

    options = PipelineOptions(
        update_compatibility_version=compat_version,
        # Disable unrelated compatibility change.
        force_cloudpickle_deterministic_coders=True)
    # Need to test this with the DirectRunner to avoid serializing mocks
    with TestPipeline('DirectRunner', options=options) as p:
      _ = p | beam.Create(_ELEMENTS) | transform

    reshuffle_before_load = compat_version is None
    assert transform.reshuffle_before_load == reshuffle_before_load

  def test_load_job_id_used(self):
    job_reference = bigquery_api.JobReference()
    job_reference.projectId = 'loadJobProject'
    job_reference.jobId = 'job_name1'

    result_job = bigquery_api.Job()
    result_job.jobReference = job_reference

    mock_job = mock.Mock()
    mock_job.status.state = 'DONE'
    mock_job.status.errorResult = None
    mock_job.jobReference = job_reference

    bq_client = mock.Mock()
    bq_client.jobs.Get.return_value = mock_job

    bq_client.jobs.Insert.return_value = result_job

    transform = bqfl.BigQueryBatchFileLoads(
        'project1:dataset1.table1',
        custom_gcs_temp_location=self._new_tempdir(),
        test_client=bq_client,
        validate=False,
        load_job_project_id='loadJobProject')

    # TODO(https://github.com/apache/beam/issues/34549): This test relies on
    # lineage metrics which Prism doesn't seem to handle correctly. Defaulting
    # to FnApiRunner instead.
    with TestPipeline('FnApiRunner') as p:
      outputs = p | beam.Create(_ELEMENTS) | transform
      jobs = outputs[bqfl.BigQueryBatchFileLoads.DESTINATION_JOBID_PAIRS] \
             | "GetJobs" >> beam.Map(lambda x: x[1])

      assert_that(jobs, equal_to([job_reference]), label='CheckJobProjectIds')
    self.assertSetEqual(
        Lineage.query(p.result.metrics(), Lineage.SINK),
        set(["bigquery:project1.dataset1.table1"]))

  def test_load_job_id_use_for_copy_job(self):
    destination = 'project1:dataset1.table1'

    job_reference = bigquery_api.JobReference()
    job_reference.projectId = 'loadJobProject'
    job_reference.jobId = _VALID_AUTO_LOAD_JOB_ID
    result_job = mock.Mock()
    result_job.jobReference = job_reference

    mock_job = mock.Mock()
    mock_job.status.state = 'DONE'
    mock_job.status.errorResult = None
    mock_job.jobReference = job_reference

    bq_client = mock.Mock()
    bq_client.jobs.Get.return_value = mock_job

    bq_client.jobs.Insert.return_value = result_job
    bq_client.tables.Delete.return_value = None

    # TODO(https://github.com/apache/beam/issues/34549): This test relies on
    # lineage metrics which Prism doesn't seem to handle correctly. Defaulting
    # to FnApiRunner instead.
    with TestPipeline('FnApiRunner') as p:
      outputs = (
          p
          | beam.Create(_ELEMENTS, reshuffle=False)
          | bqfl.BigQueryBatchFileLoads(
              destination,
              custom_gcs_temp_location=self._new_tempdir(),
              test_client=bq_client,
              validate=False,
              temp_file_format=bigquery_tools.FileFormat.JSON,
              max_file_size=45,
              max_partition_size=80,
              max_files_per_partition=2,
              load_job_project_id='loadJobProject'))

      dest_copy_jobs = outputs[
          bqfl.BigQueryBatchFileLoads.DESTINATION_COPY_JOBID_PAIRS]

      copy_jobs = dest_copy_jobs | "GetCopyJobs" >> beam.Map(lambda x: x[1])

      assert_that(
          copy_jobs,
          equal_to([
              job_reference,
              job_reference,
              job_reference,
              job_reference,
              job_reference,
              job_reference
          ]),
          label='CheckCopyJobProjectIds')
    self.assertSetEqual(
        Lineage.query(p.result.metrics(), Lineage.SINK),
        set(["bigquery:project1.dataset1.table1"]))

  @mock.patch('time.sleep')
  def test_wait_for_load_job_completion(self, sleep_mock):
    job_1 = bigquery_api.Job()
    job_1.jobReference = bigquery_api.JobReference()
    job_1.jobReference.projectId = 'project1'
    job_1.jobReference.jobId = 'jobId1'
    job_2 = bigquery_api.Job()
    job_2.jobReference = bigquery_api.JobReference()
    job_2.jobReference.projectId = 'project1'
    job_2.jobReference.jobId = 'jobId2'

    job_1_waiting = mock.Mock()
    job_1_waiting.status.state = 'RUNNING'
    job_2_done = mock.Mock()
    job_2_done.status.state = 'DONE'
    job_2_done.status.errorResult = None

    job_1_done = mock.Mock()
    job_1_done.status.state = 'DONE'
    job_1_done.status.errorResult = None

    bq_client = mock.Mock()
    bq_client.jobs.Get.side_effect = [
        job_1_waiting, job_2_done, job_1_done, job_2_done
    ]
    partition_1 = ('project:dataset.table0', (0, ['file0']))
    partition_2 = ('project:dataset.table1', (1, ['file1']))
    bq_client.jobs.Insert.side_effect = [job_1, job_2]
    test_job_prefix = "test_job"

    expected_dest_jobref_list = [(partition_1[0], job_1.jobReference),
                                 (partition_2[0], job_2.jobReference)]
    with TestPipeline('DirectRunner') as p:
      partitions = p | beam.Create([partition_1, partition_2], reshuffle=False)
      outputs = (
          partitions
          | beam.ParDo(
              bqfl.TriggerLoadJobs(test_client=bq_client), test_job_prefix))

      assert_that(outputs, equal_to(expected_dest_jobref_list))

    sleep_mock.assert_called_once()

  @mock.patch('time.sleep')
  def test_one_load_job_failed_after_waiting(self, sleep_mock):
    job_1 = bigquery_api.Job()
    job_1.jobReference = bigquery_api.JobReference()
    job_1.jobReference.projectId = 'project1'
    job_1.jobReference.jobId = 'jobId1'
    job_2 = bigquery_api.Job()
    job_2.jobReference = bigquery_api.JobReference()
    job_2.jobReference.projectId = 'project1'
    job_2.jobReference.jobId = 'jobId2'

    job_1_waiting = mock.Mock()
    job_1_waiting.status.state = 'RUNNING'
    job_2_done = mock.Mock()
    job_2_done.status.state = 'DONE'
    job_2_done.status.errorResult = None

    job_1_error = mock.Mock()
    job_1_error.status.state = 'DONE'
    job_1_error.status.errorResult = 'Some problems happened'

    bq_client = mock.Mock()
    bq_client.jobs.Get.side_effect = [
        job_1_waiting, job_2_done, job_1_error, job_2_done
    ]
    partition_1 = ('project:dataset.table0', (0, ['file0']))
    partition_2 = ('project:dataset.table1', (1, ['file1']))
    bq_client.jobs.Insert.side_effect = [job_1, job_2]
    test_job_prefix = "test_job"

    with self.assertRaises(Exception):
      with TestPipeline('DirectRunner') as p:
        partitions = p | beam.Create([partition_1, partition_2],
                                     reshuffle=False)
        _ = (
            partitions
            | beam.ParDo(
                bqfl.TriggerLoadJobs(test_client=bq_client), test_job_prefix))

    sleep_mock.assert_called_once()

  def test_temporary_table_load_inherits_destination_time_partitioning(self):
    destination = 'project1:dataset1.table1'
    partition = (destination, (0, ['gs://bucket/file1']))
    job_reference = bigquery_api.JobReference(
        projectId='project1', jobId='job_name1')
    destination_table = bigquery_api.Table(
        timePartitioning=bigquery_api.TimePartitioning(type='DAY'))

    dofn = bqfl.TriggerLoadJobs(
        schema=_ELEMENTS_SCHEMA, test_client=mock.Mock(), temporary_tables=True)
    dofn.start_bundle()
    dofn.bq_wrapper.get_table = mock.Mock(return_value=destination_table)
    dofn.bq_wrapper.perform_load_job = mock.Mock(return_value=job_reference)

    list(
        dofn.process(
            partition, _VALID_AUTO_LOAD_PREFIX, pane_info=mock.Mock(index=0)))

    load_call = dofn.bq_wrapper.perform_load_job.call_args.kwargs
    self.assertEqual(
        load_call['additional_load_parameters']['timePartitioning'],
        destination_table.timePartitioning)
    dofn.bq_wrapper.get_table.assert_called_once_with(
        project_id='project1', dataset_id='dataset1', table_id='table1')

  def test_temporary_table_load_inherits_destination_range_partitioning(self):
    destination = 'project1:dataset1.table1'
    partition = (destination, (0, ['gs://bucket/file1']))
    job_reference = bigquery_api.JobReference(
        projectId='project1', jobId='job_name1')
    destination_table = bigquery_api.Table(
        rangePartitioning=bigquery_api.RangePartitioning())

    dofn = bqfl.TriggerLoadJobs(
        schema=_ELEMENTS_SCHEMA, test_client=mock.Mock(), temporary_tables=True)
    dofn.start_bundle()
    dofn.bq_wrapper.get_table = mock.Mock(return_value=destination_table)
    dofn.bq_wrapper.perform_load_job = mock.Mock(return_value=job_reference)

    list(
        dofn.process(
            partition, _VALID_AUTO_LOAD_PREFIX, pane_info=mock.Mock(index=0)))

    load_call = dofn.bq_wrapper.perform_load_job.call_args.kwargs
    self.assertEqual(
        load_call['additional_load_parameters']['rangePartitioning'],
        destination_table.rangePartitioning)
    dofn.bq_wrapper.get_table.assert_called_once_with(
        project_id='project1', dataset_id='dataset1', table_id='table1')

  def test_temporary_table_load_keeps_explicit_partitioning_parameters(self):
    destination = 'project1:dataset1.table1'
    partition = (destination, (0, ['gs://bucket/file1']))
    explicit_partitioning = {'timePartitioning': {'type': 'DAY'}}
    job_reference = bigquery_api.JobReference(
        projectId='project1', jobId='job_name1')

    dofn = bqfl.TriggerLoadJobs(
        schema=_ELEMENTS_SCHEMA,
        test_client=mock.Mock(),
        temporary_tables=True,
        additional_bq_parameters=explicit_partitioning)
    dofn.start_bundle()
    dofn.bq_wrapper.get_table = mock.Mock()
    dofn.bq_wrapper.perform_load_job = mock.Mock(return_value=job_reference)

    list(
        dofn.process(
            partition, _VALID_AUTO_LOAD_PREFIX, pane_info=mock.Mock(index=0)))

    load_call = dofn.bq_wrapper.perform_load_job.call_args.kwargs
    self.assertEqual(
        load_call['additional_load_parameters'], explicit_partitioning)
    dofn.bq_wrapper.get_table.assert_not_called()

  def test_temporary_table_load_uses_cached_schema_with_explicit_partitioning(
      self):
    destination = 'project1:dataset1.table1'
    partition = (destination, (0, ['gs://bucket/file1']))
    explicit_partitioning = {'timePartitioning': {'type': 'DAY'}}
    job_reference = bigquery_api.JobReference(
        projectId='project1', jobId='job_name1')
    table_reference = bigquery_tools.parse_table_reference(destination)
    hashed_dest = bigquery_tools.get_hashable_destination(table_reference)

    dofn = bqfl.TriggerLoadJobs(
        schema=None,
        test_client=mock.Mock(),
        temporary_tables=True,
        additional_bq_parameters=explicit_partitioning)
    dofn.start_bundle()
    dofn.schema_cache[hashed_dest] = _ELEMENTS_SCHEMA
    dofn.bq_wrapper.get_table = mock.Mock()
    dofn.bq_wrapper.perform_load_job = mock.Mock(return_value=job_reference)

    list(
        dofn.process(
            partition, _VALID_AUTO_LOAD_PREFIX, pane_info=mock.Mock(index=0)))

    load_call = dofn.bq_wrapper.perform_load_job.call_args.kwargs
    self.assertEqual(load_call['schema'], _ELEMENTS_SCHEMA)
    self.assertEqual(
        load_call['additional_load_parameters'], explicit_partitioning)
    dofn.bq_wrapper.get_table.assert_not_called()

  def test_temporary_table_load_caches_destination_table_per_bundle(self):
    destination = 'project1:dataset1.table1'
    first_partition = (destination, (0, ['gs://bucket/file1']))
    second_partition = (destination, (1, ['gs://bucket/file2']))
    job_reference = bigquery_api.JobReference(
        projectId='project1', jobId='job_name1')
    destination_table = bigquery_api.Table(
        timePartitioning=bigquery_api.TimePartitioning(type='DAY'))

    dofn = bqfl.TriggerLoadJobs(
        schema=_ELEMENTS_SCHEMA, test_client=mock.Mock(), temporary_tables=True)
    dofn.start_bundle()
    dofn.bq_wrapper.get_table = mock.Mock(return_value=destination_table)
    dofn.bq_wrapper.perform_load_job = mock.Mock(return_value=job_reference)

    list(
        dofn.process(
            first_partition,
            _VALID_AUTO_LOAD_PREFIX,
            pane_info=mock.Mock(index=0)))
    list(
        dofn.process(
            second_partition,
            _VALID_AUTO_LOAD_PREFIX,
            pane_info=mock.Mock(index=1)))

    dofn.bq_wrapper.get_table.assert_called_once_with(
        project_id='project1', dataset_id='dataset1', table_id='table1')
    load_call = dofn.bq_wrapper.perform_load_job.call_args.kwargs
    self.assertEqual(
        load_call['additional_load_parameters']['timePartitioning'],
        destination_table.timePartitioning)

  def test_temporary_table_load_ignores_invalid_mock_partitioning_metadata(
      self):
    destination = 'project1:dataset1.table1'
    partition = (destination, (0, ['gs://bucket/file1']))
    job_reference = bigquery_api.JobReference(
        projectId='project1', jobId='job_name1')
    destination_table = mock.Mock()
    destination_table.timePartitioning = mock.Mock()
    destination_table.rangePartitioning = mock.Mock()

    dofn = bqfl.TriggerLoadJobs(
        schema=_ELEMENTS_SCHEMA, test_client=mock.Mock(), temporary_tables=True)
    dofn.start_bundle()
    dofn.bq_wrapper.get_table = mock.Mock(return_value=destination_table)
    dofn.bq_wrapper.perform_load_job = mock.Mock(return_value=job_reference)

    list(
        dofn.process(
            partition, _VALID_AUTO_LOAD_PREFIX, pane_info=mock.Mock(index=0)))

    load_call = dofn.bq_wrapper.perform_load_job.call_args.kwargs
    self.assertNotIn(
        'timePartitioning', load_call['additional_load_parameters'])
    self.assertNotIn(
        'rangePartitioning', load_call['additional_load_parameters'])
    dofn.bq_wrapper.get_table.assert_called_once_with(
        project_id='project1', dataset_id='dataset1', table_id='table1')

  def test_multiple_partition_files(self):
    destination = 'project1:dataset1.table1'

    job_reference = bigquery_api.JobReference()
    job_reference.projectId = 'project1'
    job_reference.jobId = _VALID_AUTO_LOAD_JOB_ID
    result_job = mock.Mock()
    result_job.jobReference = job_reference

    mock_job = mock.Mock()
    mock_job.status.state = 'DONE'
    mock_job.status.errorResult = None
    mock_job.jobReference = job_reference

    bq_client = mock.Mock()
    bq_client.jobs.Get.return_value = mock_job

    bq_client.jobs.Insert.return_value = result_job
    bq_client.tables.Delete.return_value = None

    # TODO(https://github.com/apache/beam/issues/34549): This test relies on
    # lineage metrics which Prism doesn't seem to handle correctly. Defaulting
    # to FnApiRunner instead.
    with TestPipeline('FnApiRunner') as p:
      outputs = (
          p
          | beam.Create(_ELEMENTS, reshuffle=False)
          | bqfl.BigQueryBatchFileLoads(
              destination,
              custom_gcs_temp_location=self._new_tempdir(),
              test_client=bq_client,
              validate=False,
              temp_file_format=bigquery_tools.FileFormat.JSON,
              max_file_size=45,
              max_partition_size=80,
              max_files_per_partition=2))

      dest_files = outputs[bqfl.BigQueryBatchFileLoads.DESTINATION_FILE_PAIRS]
      dest_load_jobs = outputs[
          bqfl.BigQueryBatchFileLoads.DESTINATION_JOBID_PAIRS]
      dest_copy_jobs = outputs[
          bqfl.BigQueryBatchFileLoads.DESTINATION_COPY_JOBID_PAIRS]

      load_jobs = dest_load_jobs | "GetLoadJobs" >> beam.Map(lambda x: x[1])
      copy_jobs = dest_copy_jobs | "GetCopyJobs" >> beam.Map(lambda x: x[1])

      files = dest_files | "GetFiles" >> beam.Map(lambda x: x[1][0])
      destinations = (
          dest_files
          | "GetDests" >> beam.Map(
              lambda x: (bigquery_tools.get_hashable_destination(x[0]), x[1]))
          | "GetUniques" >> combiners.Count.PerKey()
          | "GetFinalDests" >> beam.Keys())

      # All files exist
      _ = (
          files
          | beam.Map(lambda x: hamcrest_assert(os.path.exists(x), is_(True))))

      # One file per destination
      assert_that(
          files | "CountFiles" >> combiners.Count.Globally(),
          equal_to([6]),
          label='CheckFileCount')

      assert_that(
          destinations, equal_to([destination]), label='CheckDestinations')

      assert_that(
          load_jobs | "CountLoadJobs" >> combiners.Count.Globally(),
          equal_to([6]),
          label='CheckLoadJobCount')
      assert_that(
          copy_jobs | "CountCopyJobs" >> combiners.Count.Globally(),
          equal_to([6]),
          label='CheckCopyJobCount')
    self.assertSetEqual(
        Lineage.query(p.result.metrics(), Lineage.SINK),
        set(["bigquery:project1.dataset1.table1"]))

  @parameterized.expand([
      param(write_disposition=BigQueryDisposition.WRITE_TRUNCATE),
      param(write_disposition=BigQueryDisposition.WRITE_EMPTY)
  ])
  @mock.patch(
      'apache_beam.io.gcp.bigquery_file_loads.TriggerCopyJobs.process',
      wraps=lambda *x: None)
  def test_multiple_partition_files_write_dispositions(
      self, mock_call_process, write_disposition):
    destination = 'project1:dataset1.table1'

    job_reference = bigquery_api.JobReference()
    job_reference.projectId = 'project1'
    job_reference.jobId = _VALID_AUTO_LOAD_JOB_ID
    result_job = mock.Mock()
    result_job.jobReference = job_reference

    mock_job = mock.Mock()
    mock_job.status.state = 'DONE'
    mock_job.status.errorResult = None
    mock_job.jobReference = job_reference

    bq_client = mock.Mock()
    bq_client.jobs.Get.return_value = mock_job

    bq_client.jobs.Insert.return_value = result_job
    bq_client.tables.Delete.return_value = None

    with TestPipeline('DirectRunner') as p:
      _ = (
          p
          | beam.Create(_ELEMENTS, reshuffle=False)
          | bqfl.BigQueryBatchFileLoads(
              destination,
              custom_gcs_temp_location=self._new_tempdir(),
              test_client=bq_client,
              validate=False,
              temp_file_format=bigquery_tools.FileFormat.JSON,
              max_file_size=45,
              max_partition_size=80,
              max_files_per_partition=2,
              write_disposition=write_disposition))
    # TriggerCopyJob only processes once
    self.assertEqual(mock_call_process.call_count, 1)

  @mock.patch(
      'apache_beam.io.gcp.bigquery_tools.BigQueryWrapper.wait_for_bq_job')
  @mock.patch(
      'apache_beam.io.gcp.bigquery_tools.BigQueryWrapper._insert_copy_job')
  @mock.patch(
      'apache_beam.io.gcp.bigquery_tools.BigQueryWrapper._start_job',
      wraps=BigQueryWrapper._start_job)
  def test_multiple_identical_destinations_on_write_truncate(
      self, mock_perform_start_job, mock_insert_copy_job, mock_wait_for_bq_job):
    """
    Test that multiple identical table names,
     but under different datasets are handled correctly.
    This essentially means that the `write_disposition` is set
     to `WRITE_TRUNCATE` for the first job and `WRITE_APPEND` for the rest.

    Previously this was not the case and all jobs were set to `WRITE_APPEND`
     from the 2nd table that was named identically with at least
     one previous table - but from different dataset.
    """
    def dynamic_destination_resolver(element, *side_inputs):
      """A dynamic destination resolver that returns a destination strictly the
       same table, but different dataset."""
      if element['name'] == 'beam':
        return 'project1:dataset1.table1'
      elif element['name'] == 'flink':
        return 'project1:dataset2.table1'

      return 'project1:dataset3.table1'

    job_reference = bigquery_api.JobReference()
    job_reference.projectId = 'project1'
    job_reference.jobId = _VALID_AUTO_LOAD_JOB_ID
    result_job = mock.Mock()
    result_job.jobReference = job_reference

    mock_job = mock.Mock()
    mock_job.status.state = 'DONE'
    mock_job.status.errorResult = None
    mock_job.jobReference = job_reference

    bq_client = mock.Mock()
    bq_client.jobs.Get.return_value = mock_job

    bq_client.jobs.Insert.return_value = result_job
    bq_client.tables.Delete.return_value = None

    m = bigquery_tools.BigQueryWrapper(bq_client)
    m.wait_for_bq_job = mock.Mock()
    m.wait_for_bq_job.return_value = None

    mock_jobs = [
        Mock(
            jobReference=bigquery_api.JobReference(
                jobId=_VALID_AUTO_LOAD_JOB_ID))
        # Order matters in a sense to prove that jobs with different ids
        #  (`2` & `3`) are run with `WRITE_APPEND` without this current fix.
        for _ in [1, 1, 1, 1, 1]
    ]
    mock_perform_start_job.side_effect = mock_jobs

    # For now we don't care about the return value.
    mock_insert_copy_job.return_value = None

    # Pin to FnApiRunner for now to make mocks act appropriately.
    # TODO(https://github.com/apache/beam/issues/34549)
    with TestPipeline('FnApiRunner') as p:
      _ = (
          p
          | beam.Create([
              {
                  'name': 'beam', 'language': 'java'
              },
              {
                  'name': 'flink', 'language': 'java'
              },
              {
                  'name': 'beam', 'language': 'java'
              },
              {
                  'name': 'spark', 'language': 'java'
              },
              {
                  'name': 'beam', 'language': 'java'
              },
          ],
                        reshuffle=False)
          | bqfl.BigQueryBatchFileLoads(
              dynamic_destination_resolver,
              custom_gcs_temp_location=self._new_tempdir(),
              test_client=bq_client,
              validate=False,
              temp_file_format=bigquery_tools.FileFormat.JSON,
              max_file_size=45,
              max_partition_size=80,
              max_files_per_partition=3,
              write_disposition=BigQueryDisposition.WRITE_TRUNCATE))

    from apache_beam.io.gcp.internal.clients.bigquery import TableReference
    mock_insert_copy_job.assert_has_calls(
        [
            call(
                'project1',
                mock.ANY,
                TableReference(
                    datasetId='dataset1',
                    projectId='project1',
                    tableId=_VALID_AUTO_LOAD_JOB_ID),
                TableReference(
                    datasetId='dataset1',
                    projectId='project1',
                    tableId='table1'),
                create_disposition=None,
                write_disposition='WRITE_TRUNCATE',
                job_labels={'step_name': 'bigquerybatchfileloads'}),
            call(
                'project1',
                mock.ANY,
                TableReference(
                    datasetId='dataset1',
                    projectId='project1',
                    tableId=_VALID_AUTO_LOAD_JOB_ID),
                TableReference(
                    datasetId='dataset1',
                    projectId='project1',
                    tableId='table1'),
                create_disposition=None,
                write_disposition='WRITE_APPEND',
                job_labels={'step_name': 'bigquerybatchfileloads'}),
            call(
                'project1',
                mock.ANY,
                TableReference(
                    datasetId='dataset2',
                    projectId='project1',
                    tableId=_VALID_AUTO_LOAD_JOB_ID),
                TableReference(
                    datasetId='dataset2',
                    projectId='project1',
                    tableId='table1'),
                create_disposition=None,
                # Previously this was `WRITE_APPEND`.
                write_disposition='WRITE_TRUNCATE',
                job_labels={'step_name': 'bigquerybatchfileloads'}),
            call(
                'project1',
                mock.ANY,
                TableReference(
                    datasetId='dataset3',
                    projectId='project1',
                    tableId=_VALID_AUTO_LOAD_JOB_ID),
                TableReference(
                    datasetId='dataset3',
                    projectId='project1',
                    tableId='table1'),
                create_disposition=None,
                # Previously this was `WRITE_APPEND`.
                write_disposition='WRITE_TRUNCATE',
                job_labels={'step_name': 'bigquerybatchfileloads'}),
        ],
        any_order=True)
    self.assertEqual(4, mock_insert_copy_job.call_count)

  @parameterized.expand([
      param(is_streaming=False, with_auto_sharding=False, compat_version=None),
      param(is_streaming=True, with_auto_sharding=False, compat_version=None),
      param(is_streaming=True, with_auto_sharding=True, compat_version=None),
      param(
          is_streaming=True, with_auto_sharding=False, compat_version="2.64.0"),
      param(
          is_streaming=True, with_auto_sharding=True, compat_version="2.64.0"),
  ])
  @mock.patch(
      'apache_beam.coders.coders._should_force_use_dill', return_value=True)
  def test_triggering_frequency(
      self, mock_force_dill, is_streaming, with_auto_sharding, compat_version):

    destination = 'project1:dataset1.table1'

    job_reference = bigquery_api.JobReference()
    job_reference.projectId = 'project1'
    job_reference.jobId = 'job_name1'
    result_job = bigquery_api.Job()
    result_job.jobReference = job_reference

    mock_job = mock.Mock()
    mock_job.status.state = 'DONE'
    mock_job.status.errorResult = None
    mock_job.jobReference = job_reference

    bq_client = mock.Mock()
    bq_client.jobs.Get.return_value = mock_job
    bq_client.jobs.Insert.return_value = result_job

    # Insert a fake clock to work with auto-sharding which needs a processing
    # time timer.
    class _FakeClock(object):
      def __init__(self, now=time.time()):
        self._now = now

      def __call__(self):
        return self._now

    start_time = timestamp.Timestamp(0)
    bq_client.test_clock = _FakeClock(now=start_time)

    triggering_frequency = 20 if is_streaming else None
    transform = bqfl.BigQueryBatchFileLoads(
        destination,
        custom_gcs_temp_location=self._new_tempdir(),
        test_client=bq_client,
        validate=False,
        temp_file_format=bigquery_tools.FileFormat.JSON,
        is_streaming_pipeline=is_streaming,
        triggering_frequency=triggering_frequency,
        with_auto_sharding=with_auto_sharding)

    # Need to test this with the DirectRunner to avoid serializing mocks
    test_options = PipelineOptions(
        flags=['--allow_unsafe_triggers'],
        update_compatibility_version=compat_version)
    test_options.view_as(StandardOptions).streaming = is_streaming
    with TestPipeline(runner='BundleBasedDirectRunner',
                      options=test_options) as p:
      if is_streaming:
        _SIZE = len(_ELEMENTS)
        fisrt_batch = [
            TimestampedValue(value, start_time + i + 1)
            for i, value in enumerate(_ELEMENTS[:_SIZE // 2])
        ]
        second_batch = [
            TimestampedValue(value, start_time + _SIZE // 2 + i + 1)
            for i, value in enumerate(_ELEMENTS[_SIZE // 2:])
        ]
        # Advance processing time between batches of input elements to fire the
        # user triggers. Intentionally advance the processing time twice for the
        # auto-sharding case since we need to first fire the timer and then
        # fire the trigger.
        test_stream = (
            TestStream().advance_watermark_to(start_time).add_elements(
                fisrt_batch).advance_processing_time(
                    30).advance_processing_time(30).add_elements(second_batch).
            advance_processing_time(30).advance_processing_time(
                30).advance_watermark_to_infinity())
        input = p | test_stream
      else:
        input = p | beam.Create(_ELEMENTS)
      outputs = input | transform

      dest_files = outputs[bqfl.BigQueryBatchFileLoads.DESTINATION_FILE_PAIRS]
      dest_job = outputs[bqfl.BigQueryBatchFileLoads.DESTINATION_JOBID_PAIRS]

      files = dest_files | "GetFiles" >> beam.Map(lambda x: x[1][0])
      destinations = (
          dest_files
          | "GetDests" >> beam.Map(
              lambda x: (bigquery_tools.get_hashable_destination(x[0]), x[1]))
          | "GetUniques" >> combiners.Count.PerKey()
          | "GetFinalDests" >> beam.Keys())
      jobs = dest_job | "GetJobs" >> beam.Map(lambda x: x[1])

      # Check that all files exist.
      _ = (
          files
          | beam.Map(lambda x: hamcrest_assert(os.path.exists(x), is_(True))))

      # Expect two load jobs are generated in the streaming case due to the
      # triggering frequency. Grouping is per trigger so we expect two entries
      # in the output as opposed to one.
      file_count = files | combiners.Count.Globally().without_defaults()
      expected_file_count = [1, 1] if is_streaming else [1]
      expected_destinations = [destination, destination
                               ] if is_streaming else [destination]
      expected_jobs = [job_reference, job_reference
                       ] if is_streaming else [job_reference]
      assert_that(file_count, equal_to(expected_file_count), label='CountFiles')
      assert_that(
          destinations,
          equal_to(expected_destinations),
          label='CheckDestinations')
      assert_that(jobs, equal_to(expected_jobs), label='CheckJobs')


class TestFileLoadsQuotaProject(_TestCaseWithTempDirCleanUp):
  """Tests that the file loads DoFns attribute quota to the quota project."""
  @parameterized.expand([
      param(dofn=bqfl.UpdateDestinationSchema, quota_attr='_quota_project_id'),
      param(dofn=bqfl.TriggerCopyJobs, quota_attr='quota_project_id'),
      param(dofn=bqfl.TriggerLoadJobs, quota_attr='quota_project_id'),
      param(dofn=bqfl.DeleteTablesFn, quota_attr='quota_project_id'),
  ])
  def test_start_bundle_passes_quota_project(self, dofn, quota_attr):
    fn = dofn(quota_project_id='my-billing-project')
    self.assertEqual(getattr(fn, quota_attr), 'my-billing-project')
    with mock.patch.object(bigquery_tools, 'BigQueryWrapper') as mock_wrapper:
      fn.start_bundle()
    self.assertEqual(
        mock_wrapper.call_args.kwargs['quota_project_id'], 'my-billing-project')

  def test_expand_resolves_quota_project_from_options(self):
    options = PipelineOptions(
        ['--bigquery_quota_project_id=my-billing-project'])
    transform = bqfl.BigQueryBatchFileLoads(
        'project:dataset.table',
        custom_gcs_temp_location=self._new_tempdir(),
        test_client=mock.Mock(),
        validate=False,
        temp_file_format=bigquery_tools.FileFormat.JSON)
    p = TestPipeline(options=options)
    dofns = [
        bqfl.UpdateDestinationSchema,
        bqfl.TriggerCopyJobs,
        bqfl.TriggerLoadJobs,
        bqfl.DeleteTablesFn
    ]
    with contextlib.ExitStack() as stack:
      mocks = [
          stack.enter_context(
              mock.patch.object(
                  dofn, '__init__', autospec=True, side_effect=dofn.__init__))
          for dofn in dofns
      ]
      _ = p | beam.Create(_ELEMENTS) | transform
    self.assertEqual(transform.quota_project_id, 'my-billing-project')
    for dofn, m in zip(dofns, mocks):
      self.assertTrue(m.call_args_list, dofn.__name__)
      for c in m.call_args_list:
        self.assertEqual(c.kwargs['quota_project_id'], 'my-billing-project')


class _FindDoFnVisitor(beam.pipeline.PipelineVisitor):
  def __init__(self, dofn_cls, label_substring=None):
    self.dofn_cls = dofn_cls
    self.label_substring = label_substring
    self.found = []

  def visit_transform(self, transform_node):
    transform = transform_node.transform
    if isinstance(transform, beam.ParDo) and isinstance(transform.fn,
                                                        self.dofn_cls):
      if (self.label_substring is None or
          self.label_substring in transform_node.full_label):
        self.found.append(transform.fn)


class TestFileLoadsTableValidation(_TestCaseWithTempDirCleanUp):
  def _expand_and_find(
      self,
      dofn_cls,
      destination='project1:dataset1.table1',
      project=None,
      job_name=None,
      write_disposition=BigQueryDisposition.WRITE_APPEND,
      additional_bq_parameters=None,
      load_job_project_id=None,
      test_client=None,
      label_substring=None):
    flags = []
    if job_name is not None:
      flags.append('--job_name=%s' % job_name)
    options = PipelineOptions(flags)
    transform = bqfl.BigQueryBatchFileLoads(
        destination,
        project=project,
        schema=_ELEMENTS_SCHEMA,
        write_disposition=write_disposition,
        additional_bq_parameters=additional_bq_parameters,
        load_job_project_id=load_job_project_id,
        custom_gcs_temp_location=self._new_tempdir(),
        test_client=None,
        validate=False,
        temp_file_format=bigquery_tools.FileFormat.JSON)
    p = TestPipeline(options=options)
    _ = p | beam.Create([]) | transform
    visitor = _FindDoFnVisitor(dofn_cls, label_substring=label_substring)
    p.visit(visitor)
    self.assertTrue(
        visitor.found, 'Expected %s in pipeline' % dofn_cls.__name__)
    dofn = visitor.found[0]
    if test_client is not None:
      if hasattr(dofn, '_test_client'):
        dofn._test_client = test_client
      else:
        dofn.test_client = test_client
    return dofn

  def test_trigger_copy_jobs_accepts_valid_temp_table_ids(self):
    client = mock.Mock()
    client.jobs.Insert.side_effect = lambda req, upload=None: bigquery_api.Job(
        jobReference=req.job.jobReference, status=bigquery_api.JobStatus(
            state='DONE'))
    client.jobs.Get.return_value = bigquery_api.Job(
        status=bigquery_api.JobStatus(state='DONE'))
    copier = self._expand_and_find(
        bqfl.TriggerCopyJobs,
        destination='project1:dataset1.table1$20200101',
        job_name='bq-ingest.job+1',
        test_client=client)
    copier.setup()
    copier.start_bundle()

    valid_job_ids = [
        'beam_bq_job_LOAD_bqingest.job+1_LOAD_STEP_%s_%s_pane0_partition0' %
        ('a' * 32, 'b' * 32),
        'beam_bq_job_LOAD_bqingest.job+1_LOAD_STEP_%s_%s_pane-1_partition2' %
        ('c' * 32, 'd' * 32),
        'beam_bq_job_LOAD_AUTOMATIC_JOB_NAME_LOAD_STEP_%s_%s_pane0_partition1' %
        ('e' * 32, 'f' * 32),
    ]
    for job_id in valid_job_ids:
      copier.process_one((
          'project1:dataset1.table1$20200101',
          bigquery_api.JobReference(projectId='project1', jobId=job_id)),
                         'copy_prefix')
    self.assertEqual(len(valid_job_ids), client.jobs.Insert.call_count)

  @parameterized.expand([
      param('non_temp_table', 'existing_table'),
      param('none_job_id', None),
      param(
          'other_job_name',
          'beam_bq_job_LOAD_otherjob_LOAD_STEP_%s_%s_pane0_partition0' %
          ('a' * 32, 'b' * 32)),
      param(
          'wrong_step_id',
          'beam_bq_job_LOAD_bqingestprod_COPY_STEP_%s_%s_pane0_partition0' %
          ('a' * 32, 'b' * 32)),
      param(
          'trailing_newline',
          'beam_bq_job_LOAD_bqingestprod_LOAD_STEP_%s_%s_pane0_partition0\n' %
          ('a' * 32, 'b' * 32)),
      param(
          'unicode_digits',
          'beam_bq_job_LOAD_bqingestprod_LOAD_STEP_%s_%s_pane\u0660_partition0'
          % ('a' * 32, 'b' * 32)),
  ])
  def test_trigger_copy_jobs_rejects_unexpected_temp_table_ids(
      self, unused_name, bad_job_id):
    client = mock.Mock()
    copier = self._expand_and_find(
        bqfl.TriggerCopyJobs,
        destination='project1:dataset1.table1',
        job_name='bq-ingest-prod',
        test_client=client)
    copier.setup()
    copier.start_bundle()

    with self.assertRaises(ValueError):
      copier.process_one((
          'project1:dataset1.table1',
          bigquery_api.JobReference(projectId='project1', jobId=bad_job_id)),
                         'copy_prefix')
    client.jobs.Insert.assert_not_called()

  def test_trigger_copy_jobs_validates_entire_batch_before_copying(self):
    valid_job_id = (
        'beam_bq_job_LOAD_bqingestprod_LOAD_STEP_%s_%s_pane0_partition0' %
        ('a' * 32, 'b' * 32))
    client = mock.Mock()
    client.jobs.Insert.side_effect = lambda req, upload=None: bigquery_api.Job(
        jobReference=req.job.jobReference, status=bigquery_api.JobStatus(
            state='DONE'))
    client.jobs.Get.return_value = bigquery_api.Job(
        status=bigquery_api.JobStatus(state='DONE'))
    copier = self._expand_and_find(
        bqfl.TriggerCopyJobs,
        destination='project1:dataset1.table1',
        job_name='bq-ingest-prod',
        write_disposition=BigQueryDisposition.WRITE_TRUNCATE,
        test_client=client)
    copier.setup()
    copier.start_bundle()

    valid_elem = (
        'project1:dataset1.table1',
        bigquery_api.JobReference(projectId='project1', jobId=valid_job_id))
    bad_job_elem = (
        'project1:dataset1.table1',
        bigquery_api.JobReference(projectId='project1', jobId='existing_table'))
    bad_dest_elem = (
        'other-project:dataset1.table1',
        bigquery_api.JobReference(projectId='project1', jobId=valid_job_id))

    for bad_batch in ([valid_elem, bad_job_elem], [valid_elem, bad_dest_elem]):
      with self.assertRaises(ValueError):
        copier.process(bad_batch, 'copy_prefix')

    client.jobs.Insert.assert_not_called()
    self.assertEqual(set(), copier._observed_tables)

    # Subsequent valid batch (including a generator) still runs WRITE_TRUNCATE.
    copier.process((elem for elem in [valid_elem]), 'copy_prefix')
    client.jobs.Insert.assert_called_once()
    copy_cfg = client.jobs.Insert.call_args.args[0].job.configuration.copy
    self.assertEqual('WRITE_TRUNCATE', copy_cfg.writeDisposition)

  @parameterized.expand([
      param('non_temp_table', 'existing_table'),
      param('none_job_id', None),
      param(
          'other_job_name',
          'beam_bq_job_LOAD_otherjob_LOAD_STEP_%s_%s_pane0_partition0' %
          ('a' * 32, 'b' * 32)),
      param(
          'wrong_step_id',
          'beam_bq_job_LOAD_bqingestprod_COPY_STEP_%s_%s_pane0_partition0' %
          ('a' * 32, 'b' * 32)),
  ])
  def test_update_destination_schema_rejects_unexpected_temp_table_ids(
      self, unused_name, bad_job_id):
    client = mock.Mock()
    schema_updater = self._expand_and_find(
        bqfl.UpdateDestinationSchema,
        destination='project1:dataset1.table1',
        job_name='bq-ingest-prod',
        write_disposition=BigQueryDisposition.WRITE_APPEND,
        additional_bq_parameters={
            'schemaUpdateOptions': ['ALLOW_FIELD_ADDITION']
        },
        test_client=client)
    schema_updater.setup()
    schema_updater.start_bundle()

    with self.assertRaises(ValueError):
      schema_updater.process((
          'project1:dataset1.table1',
          bigquery_api.JobReference(
              projectId='other-project', jobId=bad_job_id, location='US')),
                             'schema_prefix')
    client.tables.Get.assert_not_called()
    client.jobs.Get.assert_not_called()
    client.jobs.Insert.assert_not_called()

  @parameterized.expand([
      param('destination_project', None, 'project1'),
      param(
          'explicit_load_job_project', 'load-job-project', 'load-job-project'),
  ])
  def test_update_destination_schema_binds_get_job_project(
      self, unused_name, load_job_project_id, expected_job_project):
    valid_job_id = (
        'beam_bq_job_LOAD_bqschemajob_LOAD_STEP_%s_%s_pane0_partition0' %
        ('a' * 32, 'b' * 32))
    temp_schema = bigquery_tools.parse_table_schema_from_json(
        '{"fields": [{"name": "name", "type": "STRING"}]}')

    client = mock.Mock()
    client.tables.Get.return_value = bigquery_api.Table(
        schema=bigquery_api.TableSchema())
    client.jobs.Get.return_value = bigquery_api.Job(
        configuration=bigquery_api.JobConfiguration(
            load=bigquery_api.JobConfigurationLoad(schema=temp_schema)),
        status=bigquery_api.JobStatus(state='DONE'))
    client.jobs.Insert.side_effect = lambda req, upload=None: bigquery_api.Job(
        jobReference=req.job.jobReference, status=bigquery_api.JobStatus(
            state='DONE'))

    schema_updater = self._expand_and_find(
        bqfl.UpdateDestinationSchema,
        destination='project1:dataset1.table1',
        job_name='bq-schema-job',
        write_disposition=BigQueryDisposition.WRITE_APPEND,
        additional_bq_parameters={
            'schemaUpdateOptions': ['ALLOW_FIELD_ADDITION']
        },
        load_job_project_id=load_job_project_id,
        test_client=client)
    schema_updater.setup()
    schema_updater.start_bundle()

    schema_updater.process((
        'project1:dataset1.table1',
        bigquery_api.JobReference(
            projectId='other-project', jobId=valid_job_id, location='US')),
                           'schema_prefix')

    client.jobs.Get.assert_called_once()
    get_job_req = client.jobs.Get.call_args.args[0]
    self.assertEqual(expected_job_project, get_job_req.projectId)
    self.assertEqual(valid_job_id, get_job_req.jobId)
    self.assertEqual('US', get_job_req.location)
    client.jobs.Insert.assert_called_once()
    self.assertEqual(
        expected_job_project, client.jobs.Insert.call_args.args[0].projectId)

  @parameterized.expand([
      param('partition_decorator_str', '0$20200101'),
      param('suffix_str', '0_extra'),
      param('negative_int', -1),
      param('bool_true', True),
      param('bool_false', False),
      param('none', None),
  ])
  def test_trigger_load_jobs_rejects_invalid_partition_keys(
      self, unused_name, bad_partition_key):
    client = mock.Mock()
    prefix = 'beam_bq_job_LOAD_bqloadjob_LOAD_STEP_' + 'a' * 32
    for label in ('TriggerLoadJobsWithTempTables',
                  'TriggerLoadJobsWithoutTempTables'):
      loader = self._expand_and_find(
          bqfl.TriggerLoadJobs,
          destination='project1:dataset1.table1',
          job_name='bq-load-job',
          test_client=client,
          label_substring=label)
      loader.setup()
      loader.start_bundle()
      with self.assertRaises(ValueError):
        list(
            loader.process((
                'project1:dataset1.table1',
                (bad_partition_key, ['gs://bucket/file0'])),
                           prefix,
                           pane_info=mock.Mock(index=0)))
    client.tables.Get.assert_not_called()
    client.jobs.Insert.assert_not_called()

  @parameterized.expand([
      param('arbitrary_prefix', 'bad_prefix'),
      param(
          'other_job_name', 'beam_bq_job_LOAD_otherjob_LOAD_STEP_' + 'a' * 32),
      param(
          'wrong_step_id', 'beam_bq_job_LOAD_bqloadjob_COPY_STEP_' + 'a' * 32),
  ])
  def test_trigger_load_jobs_rejects_malformed_temp_table_prefix(
      self, unused_name, bad_prefix):
    client = mock.Mock()
    loader = self._expand_and_find(
        bqfl.TriggerLoadJobs,
        destination='project1:dataset1.table1',
        job_name='bq-load-job',
        test_client=client,
        label_substring='TriggerLoadJobsWithTempTables')
    loader.setup()
    loader.start_bundle()

    with self.assertRaises(ValueError):
      list(
          loader.process(
              ('project1:dataset1.table1', (0, ['gs://bucket/file0'])),
              bad_prefix,
              pane_info=mock.Mock(index=0)))
    client.tables.Get.assert_not_called()
    client.jobs.Insert.assert_not_called()

  def test_trigger_load_jobs_default_job_name_rejects_malformed_prefix(self):
    client = mock.Mock()
    loader = bqfl.TriggerLoadJobs(
        schema=_ELEMENTS_SCHEMA,
        test_client=client,
        temporary_tables=True,
        job_name=None)
    loader.start_bundle()

    for bad_prefix in ('existing_table', 'test_job'):
      with self.assertRaises(ValueError):
        list(
            loader.process(
                ('project1:dataset1.table1', (0, ['gs://bucket/file0'])),
                bad_prefix,
                pane_info=mock.Mock(index=0)))
    client.tables.Get.assert_not_called()
    client.jobs.Insert.assert_not_called()

  def test_runtime_value_provider_project_resolution(self):
    valid_id = (
        'beam_bq_job_LOAD_bqruntimejob_LOAD_STEP_%s_%s_pane0_partition0' %
        ('a' * 32, 'b' * 32))
    vp.RuntimeValueProvider.set_runtime_options({'project': 'runtime-project'})
    try:
      self.assertEqual(
          'runtime-project', bqfl._resolve_default_project('fallback-project'))
      resolved = bqfl._resolve_table_reference(
          'dataset1.table1', 'fallback-project')
      self.assertEqual(
          ('runtime-project', 'dataset1', 'table1'),
          (resolved.projectId, resolved.datasetId, resolved.tableId))

      client = mock.Mock()
      client.tables.Delete.return_value = None
      delete_fn = self._expand_and_find(
          bqfl.DeleteTablesFn,
          destination='dataset1.table1',
          project='fallback-project',
          job_name='bq-runtime-job',
          test_client=client)
      delete_fn.start_bundle()
      delete_fn.process('dataset1.%s' % valid_id)
      client.tables.Delete.assert_called_once()
      delete_req = client.tables.Delete.call_args.args[0]
      self.assertEqual(
          ('runtime-project', 'dataset1', valid_id),
          (delete_req.projectId, delete_req.datasetId, delete_req.tableId))
    finally:
      vp.RuntimeValueProvider.set_runtime_options(None)

  def test_table_reference_identifier_validation(self):
    valid_refs = [
        (
            bigquery_api.TableReference(
                projectId='example.com:proj',
                datasetId='catalog.ns',
                tableId='table1$20200101'),
            ('example.com:proj', 'catalog.ns', 'table1$20200101'),
        ),
        (
            bigquery_api.TableReference(
                projectId='', datasetId='dataset1', tableId='table1'),
            ('project1', 'dataset1', 'table1'),
        ),
    ]
    for ref, expected in valid_refs:
      resolved = bqfl._resolve_table_reference(ref, 'project1')
      self.assertEqual(
          expected, (resolved.projectId, resolved.datasetId, resolved.tableId))

    invalid_refs = [
        bigquery_api.TableReference(
            projectId='project1', datasetId=None, tableId='table1'),
        bigquery_api.TableReference(
            projectId='project1', datasetId='', tableId='table1'),
        bigquery_api.TableReference(
            projectId='project1', datasetId='dataset1', tableId=None),
        bigquery_api.TableReference(
            projectId='project1', datasetId='dataset1', tableId=''),
        bigquery_api.TableReference(
            projectId='project1', datasetId='..', tableId='table1'),
        bigquery_api.TableReference(
            projectId='project1', datasetId='.', tableId='table1'),
        bigquery_api.TableReference(
            projectId='project1',
            datasetId='dataset1/tables/existing_table?x=',
            tableId='table1'),
        bigquery_api.TableReference(
            projectId='project1/datasets/ds/tables/existing?x=',
            datasetId='dataset1',
            tableId='table1'),
        bigquery_api.TableReference(
            projectId='project1', datasetId='ds:other', tableId='table1'),
        bigquery_api.TableReference(
            projectId='project1', datasetId='dataset1', tableId='t1.t2'),
        bigquery_api.TableReference(
            projectId='..:my-proj', datasetId='dataset1', tableId='table1'),
        bigquery_api.TableReference(
            projectId='.:my-proj', datasetId='dataset1', tableId='table1'),
        bigquery_api.TableReference(
            projectId='example..com:my-proj',
            datasetId='dataset1',
            tableId='table1'),
    ]
    for bad_ref in invalid_refs:
      with self.assertRaises(ValueError):
        bqfl._resolve_table_reference(bad_ref, 'project1')

  def test_hyphen_only_and_empty_job_name_normalized(self):
    bqfl._validate_temp_table_id(_VALID_AUTO_LOAD_JOB_ID, job_name=None)
    bqfl._validate_temp_table_id(_VALID_AUTO_LOAD_JOB_ID, job_name='')
    bqfl._validate_temp_table_id(_VALID_AUTO_LOAD_JOB_ID, job_name='---')
    with self.assertRaises(ValueError):
      bqfl._validate_temp_table_id('existing_table', job_name='---')

    client = mock.Mock()
    client.jobs.Insert.side_effect = lambda req, upload=None: bigquery_api.Job(
        jobReference=req.job.jobReference, status=bigquery_api.JobStatus(
            state='DONE'))
    client.jobs.Get.return_value = bigquery_api.Job(
        status=bigquery_api.JobStatus(state='DONE'))

    loader = self._expand_and_find(
        bqfl.TriggerLoadJobs,
        destination='project1:dataset1.table1',
        job_name='---',
        test_client=client,
        label_substring='TriggerLoadJobsWithTempTables')
    copier = self._expand_and_find(
        bqfl.TriggerCopyJobs,
        destination='project1:dataset1.table1',
        job_name='---',
        test_client=client)
    for dofn in (loader, copier):
      dofn.setup()
      dofn.start_bundle()

    list(
        loader.process(('project1:dataset1.table1', (0, ['gs://bucket/file0'])),
                       _VALID_AUTO_LOAD_PREFIX,
                       pane_info=mock.Mock(index=0)))
    copier.process_one((
        'project1:dataset1.table1',
        bigquery_api.JobReference(
            projectId='project1', jobId=_VALID_AUTO_LOAD_JOB_ID)),
                       'copy_prefix')
    self.assertEqual(2, client.jobs.Insert.call_count)

  @mock.patch.object(BigQueryWrapper, '_bigquery_client')
  def test_delete_tables_fn_validates_and_skips_unexpected_tables(
      self, mock_client):
    client = mock_client.return_value
    client.tables.Delete.return_value = None
    delete_fn = self._expand_and_find(
        bqfl.DeleteTablesFn,
        destination='project1:dataset1.table1',
        job_name='bq-cleanup-job',
        test_client=None)

    valid_job_table = (
        'project1:dataset1.beam_bq_job_LOAD_bqcleanupjob_LOAD_STEP_'
        '%s_%s_pane0_partition0' % ('a' * 32, 'b' * 32))
    valid_auto_table = (
        'project1:dataset1.beam_bq_job_LOAD_AUTOMATIC_JOB_NAME_LOAD_STEP_'
        '%s_%s_pane-1_partition1' % ('c' * 32, 'd' * 32))
    unexpected_tables = [
        'project1:dataset1.existing_table',
        'other-project:dataset1.beam_bq_job_LOAD_bqcleanupjob_LOAD_STEP_'
        '%s_%s_pane0_partition0' % ('a' * 32, 'b' * 32),
        'project1:other_dataset.beam_bq_job_LOAD_bqcleanupjob_LOAD_STEP_'
        '%s_%s_pane0_partition0' % ('a' * 32, 'b' * 32),
        'project1:dataset1.beam_bq_job_LOAD_otherjob_LOAD_STEP_'
        '%s_%s_pane0_partition0' % ('a' * 32, 'b' * 32),
    ]

    with self.assertLogs(bqfl._LOGGER, level='ERROR') as logs:
      with TestPipeline('FnApiRunner') as p:
        _ = (
            p
            |
            beam.Create([valid_job_table, valid_auto_table] + unexpected_tables)
            | beam.ParDo(delete_fn))

    deleted_table_ids = [
        req.args[0].tableId for req in client.tables.Delete.call_args_list
    ]
    self.assertCountEqual([
        valid_job_table.split('.', 1)[1],
        valid_auto_table.split('.', 1)[1],
    ],
                          deleted_table_ids)
    self.assertTrue(
        any(
            'Skipping deletion of unexpected table reference' in msg
            for msg in logs.output))
    metrics = p.result.metrics().query(
        MetricsFilter().with_name('skipped_invalid_temp_tables'))
    self.assertEqual(len(unexpected_tables), metrics['counters'][0].committed)

    # Dynamic destinations allow valid temp tables across projects/datasets
    # while still skipping non-temp and other-job table references.
    client.tables.Delete.reset_mock()
    dynamic_delete_fn = self._expand_and_find(
        bqfl.DeleteTablesFn,
        destination=lambda _: 'project1:dataset1.table1',
        job_name='bq-cleanup-job',
        test_client=None)
    other_project_valid = (
        'other-project:other_dataset.beam_bq_job_LOAD_bqcleanupjob_LOAD_STEP_'
        '%s_%s_pane0_partition0' % ('e' * 32, 'f' * 32))
    with self.assertLogs(bqfl._LOGGER, level='ERROR'):
      with TestPipeline('FnApiRunner') as p_dyn:
        _ = (
            p_dyn
            | beam.Create([
                valid_job_table,
                other_project_valid,
                'other-project:other_dataset.existing_table',
                unexpected_tables[3],
            ])
            | beam.ParDo(dynamic_delete_fn))
    dyn_deleted_ids = [
        req.args[0].tableId for req in client.tables.Delete.call_args_list
    ]
    self.assertCountEqual([
        valid_job_table.split('.', 1)[1],
        other_project_valid.split('.', 1)[1],
    ],
                          dyn_deleted_ids)

  def test_delete_tables_fn_table_reference_project_and_vp_variants(self):
    valid_id_1 = (
        'beam_bq_job_LOAD_bqcleanupjob_LOAD_STEP_%s_%s_pane0_partition0' %
        ('a' * 32, 'b' * 32))
    valid_id_2 = (
        'beam_bq_job_LOAD_bqcleanupjob_LOAD_STEP_%s_%s_pane0_partition1' %
        ('c' * 32, 'd' * 32))
    valid_id_3 = (
        'beam_bq_job_LOAD_bqcleanupjob_LOAD_STEP_%s_%s_pane0_partition2' %
        ('e' * 32, 'f' * 32))

    # Static ValueProvider destination with ValueProvider default project:
    # accepts TableReference (explicit and project-less) and project-less str,
    # and skips non-string/None inputs and mismatched project/dataset.
    client = mock.Mock()
    client.tables.Delete.return_value = None
    delete_fn = self._expand_and_find(
        bqfl.DeleteTablesFn,
        destination=vp.StaticValueProvider(str, 'dataset1.table1'),
        project=vp.StaticValueProvider(str, 'project1'),
        job_name='bq-cleanup-job',
        test_client=client)
    delete_fn.start_bundle()

    inputs = [
        bigquery_api.TableReference(
            projectId='project1', datasetId='dataset1', tableId=valid_id_1),
        bigquery_api.TableReference(
            projectId=None, datasetId='dataset1', tableId=valid_id_2),
        bigquery_api.TableReference(
            projectId='', datasetId='dataset1', tableId=valid_id_3),
        'dataset1.%s' % valid_id_3,
        None,
        12345,
        bigquery_api.TableReference(
            projectId='other-project', datasetId='dataset1',
            tableId=valid_id_1),
    ]
    with self.assertLogs(bqfl._LOGGER, level='ERROR'):
      for item in inputs:
        delete_fn.process(item)

    deleted = [
        (req.args[0].projectId, req.args[0].datasetId, req.args[0].tableId)
        for req in client.tables.Delete.call_args_list
    ]
    self.assertCountEqual([
        ('project1', 'dataset1', valid_id_1),
        ('project1', 'dataset1', valid_id_2),
        ('project1', 'dataset1', valid_id_3),
        ('project1', 'dataset1', valid_id_3),
    ],
                          deleted)

    # Static destination in a different project rejects project-less inputs
    # whose default project resolves to project1.
    cross_proj_client = mock.Mock()
    cross_proj_delete_fn = self._expand_and_find(
        bqfl.DeleteTablesFn,
        destination='other-project:dataset1.table1',
        project='project1',
        job_name='bq-cleanup-job',
        test_client=cross_proj_client)
    cross_proj_delete_fn.start_bundle()
    with self.assertLogs(bqfl._LOGGER, level='ERROR'):
      cross_proj_delete_fn.process('dataset1.%s' % valid_id_1)
    cross_proj_client.tables.Delete.assert_not_called()

    # Dynamic destination resolves omitted project via default project and
    # skips malformed TableReference inputs (missing fields, path injection,
    # dot segments, cross-field smuggling).
    dynamic_client = mock.Mock()
    dynamic_client.tables.Delete.return_value = None
    dynamic_delete_fn = self._expand_and_find(
        bqfl.DeleteTablesFn,
        destination=lambda _: 'dataset1.table1',
        project='project1',
        job_name='bq-cleanup-job',
        test_client=dynamic_client)
    dynamic_delete_fn.start_bundle()
    dynamic_delete_fn.process('dataset1.%s' % valid_id_1)
    malformed_dynamic_refs = [
        bigquery_api.TableReference(
            projectId='project1', datasetId=None, tableId=valid_id_1),
        bigquery_api.TableReference(
            projectId='project1', datasetId='', tableId=valid_id_1),
        bigquery_api.TableReference(
            projectId='project1', datasetId='..', tableId=valid_id_1),
        bigquery_api.TableReference(
            projectId='project1',
            datasetId='dataset1/tables/existing_table?x=',
            tableId=valid_id_1),
        bigquery_api.TableReference(
            projectId='project1/datasets/ds/tables/existing?x=',
            datasetId='dataset1',
            tableId=valid_id_1),
        bigquery_api.TableReference(
            projectId='project1', datasetId='ds:other', tableId=valid_id_1),
    ]
    with self.assertLogs(bqfl._LOGGER, level='ERROR'):
      for bad_ref in malformed_dynamic_refs:
        dynamic_delete_fn.process(bad_ref)
    dynamic_client.tables.Delete.assert_called_once()
    delete_req = dynamic_client.tables.Delete.call_args.args[0]
    self.assertEqual(
        ('project1', 'dataset1', valid_id_1),
        (delete_req.projectId, delete_req.datasetId, delete_req.tableId))

    # Project-less temp table references with no default project are skipped
    # without calling tables.Delete in both dynamic and static modes.
    for dest in (lambda _: 'dataset1.table1', 'dataset1.table1'):
      no_proj_client = mock.Mock()
      no_proj_delete_fn = self._expand_and_find(
          bqfl.DeleteTablesFn,
          destination=dest,
          project=None,
          job_name='bq-cleanup-job',
          test_client=no_proj_client)
      no_proj_delete_fn.start_bundle()
      with self.assertLogs(bqfl._LOGGER, level='ERROR'):
        no_proj_delete_fn.process('dataset1.%s' % valid_id_1)
        no_proj_delete_fn.process(
            bigquery_api.TableReference(
                projectId='', datasetId='dataset1', tableId=valid_id_1))
      no_proj_client.tables.Delete.assert_not_called()

    # Misconfigured static ValueProvider destination fails fast with ValueError
    # rather than silently skipping temp table deletion.
    for bad_static_dest in (
        vp.StaticValueProvider(str, None),
        vp.StaticValueProvider(str, 'bad/spec'),
    ):
      bad_cfg_client = mock.Mock()
      bad_cfg_delete_fn = self._expand_and_find(
          bqfl.DeleteTablesFn,
          destination=bad_static_dest,
          project='project1',
          job_name='bq-cleanup-job',
          test_client=bad_cfg_client)
      bad_cfg_delete_fn.start_bundle()
      with self.assertRaises(ValueError):
        bad_cfg_delete_fn.process('project1:dataset1.%s' % valid_id_1)
      bad_cfg_client.tables.Delete.assert_not_called()

  def test_static_destination_validation_and_rebinding(self):
    valid_job_id = (
        'beam_bq_job_LOAD_bqstaticjob_LOAD_STEP_%s_%s_pane0_partition0' %
        ('a' * 32, 'b' * 32))
    temp_schema = bigquery_tools.parse_table_schema_from_json(
        '{"fields": [{"name": "name", "type": "STRING"}]}')

    # Static destination via ValueProvider with dot syntax; verify canonical
    # matching succeeds and mismatched destinations raise ValueError across all
    # post-shuffle DoFns.
    static_vp = vp.StaticValueProvider(str, 'project1.dataset1.table1')
    client = mock.Mock()
    client.tables.Get.return_value = bigquery_api.Table(
        schema=bigquery_api.TableSchema())
    client.jobs.Insert.side_effect = lambda req, upload=None: bigquery_api.Job(
        jobReference=req.job.jobReference, status=bigquery_api.JobStatus(
            state='DONE'))
    client.jobs.Get.return_value = bigquery_api.Job(
        configuration=bigquery_api.JobConfiguration(
            load=bigquery_api.JobConfigurationLoad(schema=temp_schema)),
        status=bigquery_api.JobStatus(state='DONE'))

    loader_temp = self._expand_and_find(
        bqfl.TriggerLoadJobs,
        destination=static_vp,
        job_name='bq-static-job',
        test_client=client,
        label_substring='TriggerLoadJobsWithTempTables')
    loader_direct = self._expand_and_find(
        bqfl.TriggerLoadJobs,
        destination='dataset1.table1',
        project='project1',
        job_name='bq-static-job',
        test_client=client,
        label_substring='TriggerLoadJobsWithoutTempTables')
    schema_updater = self._expand_and_find(
        bqfl.UpdateDestinationSchema,
        destination=static_vp,
        job_name='bq-static-job',
        write_disposition=BigQueryDisposition.WRITE_APPEND,
        additional_bq_parameters={
            'schemaUpdateOptions': ['ALLOW_FIELD_ADDITION']
        },
        test_client=client)
    copier = self._expand_and_find(
        bqfl.TriggerCopyJobs,
        destination=static_vp,
        job_name='bq-static-job',
        test_client=client)

    for dofn in (loader_temp, loader_direct, schema_updater, copier):
      dofn.setup()
      dofn.start_bundle()

    mismatched_destinations = [
        'other-project:dataset1.table1',
        'project1:other_dataset.table1',
        'project1:dataset1.other_table',
        'other-project:other_dataset.other_table',
    ]
    for mismatched_dest in mismatched_destinations:
      with self.assertRaises(ValueError):
        list(
            loader_temp.process((mismatched_dest, (0, ['gs://bucket/file0'])),
                                'load_prefix',
                                pane_info=mock.Mock(index=0)))
      with self.assertRaises(ValueError):
        list(
            loader_direct.process((mismatched_dest, (0, ['gs://bucket/file1'])),
                                  'load_prefix',
                                  pane_info=mock.Mock(index=0)))
      with self.assertRaises(ValueError):
        schema_updater.process((
            mismatched_dest,
            bigquery_api.JobReference(projectId='project1',
                                      jobId=valid_job_id)),
                               'schema_prefix')
      with self.assertRaises(ValueError):
        copier.process_one((
            mismatched_dest,
            bigquery_api.JobReference(projectId='project1',
                                      jobId=valid_job_id)),
                           'copy_prefix')

    client.jobs.Insert.assert_not_called()
    client.tables.Get.assert_not_called()
    client.jobs.Get.assert_not_called()

    # Equivalent colon spelling matches dot-syntax ValueProvider across all
    # post-shuffle DoFns.
    list(
        loader_temp.process(
            ('project1:dataset1.table1', (0, ['gs://bucket/file0'])),
            'beam_bq_job_LOAD_bqstaticjob_LOAD_STEP_' + 'a' * 32,
            pane_info=mock.Mock(index=0)))
    # Omitted project resolves via default project and re-binds destination.
    list(
        loader_direct.process(
            ('dataset1.table1', (0, ['gs://bucket/file1'])),
            'beam_bq_job_LOAD_bqstaticjob_LOAD_STEP_' + 'a' * 32,
            pane_info=mock.Mock(index=0)))
    schema_updater.process((
        'project1:dataset1.table1',
        bigquery_api.JobReference(
            projectId='other-project', jobId=valid_job_id)),
                           'schema_prefix')
    copier.process_one((
        'project1:dataset1.table1',
        bigquery_api.JobReference(
            projectId='other-project', jobId=valid_job_id)),
                       'copy_prefix')

    self.assertEqual(4, client.jobs.Insert.call_count)
    temp_dest_ref = (
        client.jobs.Insert.call_args_list[0].args[0].job.configuration.load.
        destinationTable)
    self.assertEqual(('project1', 'dataset1'),
                     (temp_dest_ref.projectId, temp_dest_ref.datasetId))
    direct_dest_ref = (
        client.jobs.Insert.call_args_list[1].args[0].job.configuration.load.
        destinationTable)
    self.assertEqual(('project1', 'dataset1', 'table1'),
                     (
                         direct_dest_ref.projectId,
                         direct_dest_ref.datasetId,
                         direct_dest_ref.tableId))
    schema_dest_ref = (
        client.jobs.Insert.call_args_list[2].args[0].job.configuration.load.
        destinationTable)
    self.assertEqual(('project1', 'dataset1', 'table1'),
                     (
                         schema_dest_ref.projectId,
                         schema_dest_ref.datasetId,
                         schema_dest_ref.tableId))
    self.assertEqual(
        'project1', client.jobs.Get.call_args_list[0].args[0].projectId)
    copy_cfg = (
        client.jobs.Insert.call_args_list[3].args[0].job.configuration.copy)
    self.assertEqual(('project1', 'dataset1', 'table1'),
                     (
                         copy_cfg.destinationTable.projectId,
                         copy_cfg.destinationTable.datasetId,
                         copy_cfg.destinationTable.tableId))
    self.assertEqual(('project1', 'dataset1', valid_job_id),
                     (
                         copy_cfg.sourceTable.projectId,
                         copy_cfg.sourceTable.datasetId,
                         copy_cfg.sourceTable.tableId))


class BigQueryFileLoadsIT(unittest.TestCase):

  BIG_QUERY_SCHEMA = (
      '{"fields": [{"name": "name","type": "STRING"},'
      '{"name": "language","type": "STRING"}]}')

  BIG_QUERY_SCHEMA_2 = (
      '{"fields": [{"name": "name","type": "STRING"},'
      '{"name": "foundation","type": "STRING"}]}')

  BIG_QUERY_STREAMING_SCHEMA = ({
      'fields': [{
          'name': 'Integr', 'type': 'INTEGER', 'mode': 'NULLABLE'
      }]
  })

  def setUp(self):
    self.test_pipeline = TestPipeline(is_integration_test=True)
    self.runner_name = type(self.test_pipeline.runner).__name__
    self.project = self.test_pipeline.get_option('project')

    self.dataset_id = '%s%d%s' % (
        bigquery_tools._TEMP_DATASET_PREFIX,
        int(time.time()),
        secrets.token_hex(3))
    self.bigquery_client = bigquery_tools.BigQueryWrapper()
    self.bigquery_client.get_or_create_dataset(self.project, self.dataset_id)
    self.output_table = "%s.output_table" % (self.dataset_id)
    _LOGGER.info(
        "Created dataset %s in project %s", self.dataset_id, self.project)

  @pytest.mark.it_postcommit
  def test_batch_copy_jobs_with_no_input_schema(self):
    schema_1 = "col_1:INTEGER"
    schema_2 = "col_2:INTEGER"

    # create two tables with different schemas
    # test to make sure this works with dynamic destinations too
    self.bigquery_client.get_or_create_table(
        project_id=self.project,
        dataset_id=self.dataset_id,
        table_id="output_table_1",
        schema=bigquery_tools.get_table_schema_from_string(schema_1),
        create_disposition='CREATE_IF_NEEDED',
        write_disposition='WRITE_APPEND')
    self.bigquery_client.get_or_create_table(
        project_id=self.project,
        dataset_id=self.dataset_id,
        table_id="output_table_2",
        schema=bigquery_tools.get_table_schema_from_string(schema_2),
        create_disposition='CREATE_IF_NEEDED',
        write_disposition='WRITE_APPEND')

    verifiers = [
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT * FROM %s" % (self.output_table + "_1"),
            data=[(i, ) for i in range(5)]),
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT * FROM %s" % (self.output_table + "_2"),
            data=[(i, ) for i in range(5, 10)])
    ]

    output = self.output_table

    def callable_table(el: dict):
      dest = output
      if "col_1" in el:
        dest += "_1"
      elif "col_2" in el:
        dest += "_2"
      return dest

    args = self.test_pipeline.get_full_options_as_args()

    with beam.Pipeline(argv=args) as p:
      # 0...4 going to table 1
      # 5...9 going to table 2
      items = [{"col_1": i} for i in range(5)]
      items.extend([{"col_2": i} for i in range(5, 10)])
      _ = (
          p | beam.Create(items) | bigquery.WriteToBigQuery(
              table=callable_table,
              create_disposition="CREATE_NEVER",
              write_disposition="WRITE_APPEND",
              # reduce load job size to induce copy jobs
              max_file_size=10,
              max_partition_size=20))

    hamcrest_assert(p, all_of(*verifiers))

  @pytest.mark.it_postcommit
  def test_multiple_destinations_transform(self):
    output_table_1 = '%s%s' % (self.output_table, 1)
    output_table_2 = '%s%s' % (self.output_table, 2)
    output_table_3 = '%s%s' % (self.output_table, 3)
    output_table_4 = '%s%s' % (self.output_table, 4)
    schema1 = bigquery.WriteToBigQuery.get_dict_table_schema(
        bigquery_tools.parse_table_schema_from_json(self.BIG_QUERY_SCHEMA))
    schema2 = bigquery.WriteToBigQuery.get_dict_table_schema(
        bigquery_tools.parse_table_schema_from_json(self.BIG_QUERY_SCHEMA_2))

    schema_kv_pairs = [(output_table_1, schema1), (output_table_2, schema2),
                       (output_table_3, schema1), (output_table_4, schema2)]
    pipeline_verifiers = [
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT name, language FROM %s" % output_table_1,
            data=[(d['name'], d['language']) for d in _ELEMENTS
                  if 'language' in d]),
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT name, foundation FROM %s" % output_table_2,
            data=[(d['name'], d['foundation']) for d in _ELEMENTS
                  if 'foundation' in d]),
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT name, language FROM %s" % output_table_3,
            data=[(d['name'], d['language']) for d in _ELEMENTS
                  if 'language' in d]),
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT name, foundation FROM %s" % output_table_4,
            data=[(d['name'], d['foundation']) for d in _ELEMENTS
                  if 'foundation' in d])
    ]

    args = self.test_pipeline.get_full_options_as_args()

    with beam.Pipeline(argv=args) as p:
      input = p | beam.Create(_ELEMENTS, reshuffle=False)

      schema_map_pcv = beam.pvalue.AsDict(
          p | "MakeSchemas" >> beam.Create(schema_kv_pairs))

      table_record_pcv = beam.pvalue.AsDict(
          p | "MakeTables" >> beam.Create([('table1', output_table_1),
                                           ('table2', output_table_2)]))

      # Get all input in same machine
      input = (
          input
          | beam.Map(lambda x: (None, x))
          | beam.GroupByKey()
          | beam.FlatMap(lambda elm: elm[1]))

      _ = (
          input | "WriteWithMultipleDestsFreely" >> bigquery.WriteToBigQuery(
              table=lambda x, tables:
              (tables['table1'] if 'language' in x else tables['table2']),
              table_side_inputs=(table_record_pcv, ),
              schema=lambda dest, schema_map: schema_map.get(dest, None),
              schema_side_inputs=(schema_map_pcv, ),
              create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
              write_disposition=beam.io.BigQueryDisposition.WRITE_EMPTY))

      _ = (
          input | "WriteWithMultipleDests" >> bigquery.WriteToBigQuery(
              table=lambda x:
              (output_table_3 if 'language' in x else output_table_4),
              schema=lambda dest, schema_map: schema_map.get(dest, None),
              schema_side_inputs=(schema_map_pcv, ),
              create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
              write_disposition=beam.io.BigQueryDisposition.WRITE_EMPTY,
              max_file_size=20,
              max_files_per_bundle=-1))
    hamcrest_assert(p, all_of(*pipeline_verifiers))

  @pytest.mark.it_postcommit
  def test_bqfl_streaming(self):
    if isinstance(self.test_pipeline.runner, TestDataflowRunner):
      self.skipTest("TestStream is not supported on TestDataflowRunner")
    output_table = '%s_%s' % (self.output_table, 'ints')
    _SIZE = 100
    schema = self.BIG_QUERY_STREAMING_SCHEMA
    l = [{'Integr': i} for i in range(_SIZE)]

    bq_matcher = BigqueryFullResultStreamingMatcher(
        project=self.project,
        query="SELECT Integr FROM %s" % output_table,
        data=[(i, ) for i in range(100)])

    args = self.test_pipeline.get_full_options_as_args(
        on_success_matcher=bq_matcher,
        streaming=True,
        allow_unsafe_triggers=True)
    with beam.Pipeline(argv=args) as p:
      stream_source = (
          TestStream().advance_watermark_to(0).advance_processing_time(
              100).add_elements(l[:_SIZE // 4]).
          advance_processing_time(100).advance_watermark_to(100).add_elements(
              l[_SIZE // 4:2 * _SIZE // 4]).advance_processing_time(
                  100).advance_watermark_to(200).add_elements(
                      l[2 * _SIZE // 4:3 * _SIZE // 4]).advance_processing_time(
                          100).advance_watermark_to(300).add_elements(
                              l[3 * _SIZE // 4:]).advance_processing_time(
                                  100).advance_watermark_to_infinity())
      _ = (p
           | stream_source
           | bigquery.WriteToBigQuery(output_table,
                                      schema=schema,
                                      method=bigquery.WriteToBigQuery \
                                        .Method.FILE_LOADS,
                                      triggering_frequency=100))

    hamcrest_assert(p, bq_matcher)

  @pytest.mark.it_postcommit
  def test_bqfl_streaming_with_copy_jobs(self):
    if isinstance(self.test_pipeline.runner, TestDataflowRunner):
      self.skipTest("TestStream is not supported on TestDataflowRunner")
    output_table = '%s_%s' % (self.output_table, 'with_copy_jobs')
    _SIZE = 100
    schema = self.BIG_QUERY_STREAMING_SCHEMA
    l = [{'Integr': i} for i in range(_SIZE)]

    bq_matcher = BigqueryFullResultStreamingMatcher(
        project=self.project,
        query="SELECT Integr FROM %s" % output_table,
        data=[(i, ) for i in range(100)])

    args = self.test_pipeline.get_full_options_as_args(
        on_success_matcher=bq_matcher,
        streaming=True,
        allow_unsafe_triggers=True)

    # Override these parameters to induce copy jobs
    bqfl._DEFAULT_MAX_FILE_SIZE = 100
    bqfl._MAXIMUM_LOAD_SIZE = 200

    with beam.Pipeline(argv=args) as p:
      stream_source = (
          TestStream().advance_watermark_to(0).advance_processing_time(
              100).add_elements(l[:_SIZE // 4]).
          advance_processing_time(100).advance_watermark_to(100).add_elements(
              l[_SIZE // 4:2 * _SIZE // 4]).advance_processing_time(
                  100).advance_watermark_to(200).add_elements(
                      l[2 * _SIZE // 4:3 * _SIZE // 4]).advance_processing_time(
                          100).advance_watermark_to(300).add_elements(
                              l[3 * _SIZE // 4:]).advance_processing_time(100).
          advance_watermark_to_infinity().advance_processing_time(100))

      _ = (p
           | stream_source
           | bigquery.WriteToBigQuery(output_table,
                                      schema=schema,
                                      method=bigquery.WriteToBigQuery \
                                      .Method.FILE_LOADS,
                                      triggering_frequency=100))

    hamcrest_assert(p, bq_matcher)

  @pytest.mark.it_postcommit
  def test_bqfl_streaming_with_dynamic_destinations(self):
    if isinstance(self.test_pipeline.runner, TestDataflowRunner):
      self.skipTest("TestStream is not supported on TestDataflowRunner")
    even_table = '%s_%s' % (self.output_table, "dynamic_dest_0")
    odd_table = '%s_%s' % (self.output_table, "dynamic_dest_1")
    output_table = lambda row: even_table if (
        row['Integr'] % 2 == 0) else odd_table
    _SIZE = 100
    schema = self.BIG_QUERY_STREAMING_SCHEMA
    l = [{'Integr': i} for i in range(_SIZE)]

    pipeline_verifiers = [
        BigqueryFullResultStreamingMatcher(
            project=self.project,
            query="SELECT Integr FROM %s" % even_table,
            data=[(i, ) for i in range(0, 100, 2)]),
        BigqueryFullResultStreamingMatcher(
            project=self.project,
            query="SELECT Integr FROM %s" % odd_table,
            data=[(i, ) for i in range(1, 100, 2)])
    ]

    args = self.test_pipeline.get_full_options_as_args(
        on_success_matcher=all_of(*pipeline_verifiers),
        streaming=True,
        allow_unsafe_triggers=True)

    with beam.Pipeline(argv=args) as p:
      stream_source = (
          TestStream().advance_watermark_to(0).advance_processing_time(
              100).add_elements(l[:_SIZE // 4]).
          advance_processing_time(100).advance_watermark_to(100).add_elements(
              l[_SIZE // 4:2 * _SIZE // 4]).advance_processing_time(
                  100).advance_watermark_to(200).add_elements(
                      l[2 * _SIZE // 4:3 * _SIZE // 4]).advance_processing_time(
                          100).advance_watermark_to(300).add_elements(
                              l[3 * _SIZE // 4:]).advance_processing_time(100).
          advance_watermark_to_infinity().advance_processing_time(100))

      _ = (p
           | stream_source
           | bigquery.WriteToBigQuery(output_table,
                                      schema=schema,
                                      method=bigquery.WriteToBigQuery \
                                      .Method.FILE_LOADS,
                                      triggering_frequency=100))
    hamcrest_assert(p, all_of(*pipeline_verifiers))

  @pytest.mark.it_postcommit
  def test_one_job_fails_all_jobs_fail(self):

    # If one of the import jobs fails, then other jobs must not be performed.
    # This is to avoid reinsertion of some records when a pipeline fails and
    # is rerun.
    output_table_1 = '%s%s' % (self.output_table, 1)
    output_table_2 = '%s%s' % (self.output_table, 2)

    self.bigquery_client.get_or_create_table(
        self.project,
        self.dataset_id,
        output_table_1.split('.')[1],
        bigquery_tools.parse_table_schema_from_json(self.BIG_QUERY_SCHEMA),
        None,
        None)
    self.bigquery_client.get_or_create_table(
        self.project,
        self.dataset_id,
        output_table_2.split('.')[1],
        bigquery_tools.parse_table_schema_from_json(self.BIG_QUERY_SCHEMA_2),
        None,
        None)

    pipeline_verifiers = [
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT name, language FROM %s" % output_table_1,
            data=[]),
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT name, foundation FROM %s" % output_table_2,
            data=[])
    ]

    args = self.test_pipeline.get_full_options_as_args()

    with self.assertRaises(Exception):
      # The pipeline below fails because neither a schema nor SCHEMA_AUTODETECT
      # are specified.
      with beam.Pipeline(argv=args) as p:
        input = p | beam.Create(_ELEMENTS)
        input2 = p | "Broken record" >> beam.Create(['language_broken_record'])

        input = (input, input2) | beam.Flatten()

        _ = (
            input | "WriteWithMultipleDests" >> bigquery.WriteToBigQuery(
                table=lambda x:
                (output_table_1 if 'language' in x else output_table_2),
                create_disposition=(
                    beam.io.BigQueryDisposition.CREATE_IF_NEEDED),
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                temp_file_format=bigquery_tools.FileFormat.JSON))

    hamcrest_assert(p, all_of(*pipeline_verifiers))

  def tearDown(self):
    request = bigquery_api.BigqueryDatasetsDeleteRequest(
        projectId=self.project, datasetId=self.dataset_id, deleteContents=True)
    try:
      _LOGGER.info(
          "Deleting dataset %s in project %s", self.dataset_id, self.project)
      self.bigquery_client.client.datasets.Delete(request)
    except HttpError:
      _LOGGER.debug(
          'Failed to clean up dataset %s in project %s',
          self.dataset_id,
          self.project)


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
