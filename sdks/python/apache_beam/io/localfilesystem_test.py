# -*- coding: utf-8 -*-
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

"""Unit tests for LocalFileSystem."""
import contextlib
import filecmp
import logging
import os
import platform
import shutil
import tempfile
import unittest

import mock
from parameterized import param
from parameterized import parameterized

from apache_beam.io import localfilesystem
from apache_beam.io.filesystem import BeamIOError
from apache_beam.io.filesystem import FileMetadata
from apache_beam.io.filesystems import FileSystems
from apache_beam.options.pipeline_options import PipelineOptions

# pytype: skip-file


def _gen_fake_join(separator):
  """Returns a callable that joins paths with the given separator."""
  def _join(first_path, *paths):
    return separator.join((first_path.rstrip(separator), ) + paths)

  return _join


def _gen_fake_split(separator):
  """Returns a callable that splits a with the given separator."""
  def _split(path):
    sep_index = path.rfind(separator)
    if sep_index >= 0:
      return (path[:sep_index], path[sep_index + 1:])
    else:
      return (path, '')

  return _split


class LocalFileSystemTest(unittest.TestCase):
  def setUp(self):
    self.tmpdir = tempfile.mkdtemp()
    pipeline_options = PipelineOptions()
    self.fs = localfilesystem.LocalFileSystem(pipeline_options)

  def tearDown(self):
    shutil.rmtree(self.tmpdir)

  @contextlib.contextmanager
  def tmpdir_as_cwd(self):
    """Context manager that sets the current working directory to a temp dir."""
    old_cwd = os.getcwd()
    os.chdir(self.tmpdir)
    try:
      yield
    finally:
      os.chdir(old_cwd)

  def test_scheme(self):
    self.assertIsNone(self.fs.scheme())
    self.assertIsNone(localfilesystem.LocalFileSystem.scheme())

  def test_create_cwd_file(self):
    with self.tmpdir_as_cwd():
      with self.fs.create("blah.txt") as f:
        f.write(b"blah")
      with open("blah.txt", "rb") as f:
        assert f.read() == b"blah"

  @mock.patch('apache_beam.io.localfilesystem.os')
  def test_unix_path_join(self, *unused_mocks):
    # Test joining of Unix paths.
    localfilesystem.os.path.join.side_effect = _gen_fake_join('/')
    self.assertEqual(
        '/tmp/path/to/file', self.fs.join('/tmp/path', 'to', 'file'))
    self.assertEqual('/tmp/path/to/file', self.fs.join('/tmp/path', 'to/file'))

  @mock.patch('apache_beam.io.localfilesystem.os')
  def test_windows_path_join(self, *unused_mocks):
    # Test joining of Windows paths.
    localfilesystem.os.path.join.side_effect = _gen_fake_join('\\')
    self.assertEqual(
        r'C:\tmp\path\to\file', self.fs.join(r'C:\tmp\path', 'to', 'file'))
    self.assertEqual(
        r'C:\tmp\path\to\file', self.fs.join(r'C:\tmp\path', r'to\file'))

  @mock.patch('apache_beam.io.localfilesystem.os')
  def test_unix_path_split(self, os_mock):
    os_mock.path.abspath.side_effect = lambda a: a
    os_mock.path.split.side_effect = _gen_fake_split('/')
    self.assertEqual(('/tmp/path/to', 'file'),
                     self.fs.split('/tmp/path/to/file'))
    # Actual os.path.split will split following to '/' and 'tmp' when run in
    # Unix.
    self.assertEqual(('', 'tmp'), self.fs.split('/tmp'))

  @mock.patch('apache_beam.io.localfilesystem.os')
  def test_windows_path_split(self, os_mock):
    os_mock.path.abspath = lambda a: a
    os_mock.path.split.side_effect = _gen_fake_split('\\')
    self.assertEqual((r'C:\tmp\path\to', 'file'),
                     self.fs.split(r'C:\tmp\path\to\file'))
    # Actual os.path.split will split following to 'C:\' and 'tmp' when run in
    # Windows.
    self.assertEqual((r'C:', 'tmp'), self.fs.split(r'C:\tmp'))

  def test_mkdirs(self):
    path = os.path.join(self.tmpdir, 't1/t2')
    self.fs.mkdirs(path)
    self.assertTrue(os.path.isdir(path))

  def test_mkdirs_failed(self):
    path = os.path.join(self.tmpdir, 't1/t2')
    self.fs.mkdirs(path)

    # Check IOError if existing directory is created
    with self.assertRaises(IOError):
      self.fs.mkdirs(path)

    with self.assertRaises(IOError):
      self.fs.mkdirs(os.path.join(self.tmpdir, 't1'))

  def test_match_file(self):
    path = os.path.join(self.tmpdir, 'f1')
    open(path, 'a').close()

    # Match files in the temp directory
    result = self.fs.match([path])[0]
    files = [f.path for f in result.metadata_list]
    self.assertEqual(files, [path])

  def test_match_file_empty(self):
    path = os.path.join(self.tmpdir, 'f2')  # Does not exist

    # Match files in the temp directory
    result = self.fs.match([path])[0]
    files = [f.path for f in result.metadata_list]
    self.assertEqual(files, [])

  def test_match_file_exception(self):
    # Match files with None so that it throws an exception
    with self.assertRaisesRegex(BeamIOError,
                                r'^Match operation failed') as error:
      self.fs.match([None])
    self.assertEqual(list(error.exception.exception_details.keys()), [None])

  @parameterized.expand([
      param('*', files=['a', 'b', os.path.join('c', 'x')], expected=['a', 'b']),
      param(
          '**',
          files=['a', os.path.join('b', 'x'), os.path.join('c', 'x')],
          expected=['a', os.path.join('b', 'x'), os.path.join('c', 'x')]),
      param(
          os.path.join('*', '*'),
          files=[
              'a',
              os.path.join('b', 'x'),
              os.path.join('c', 'x'),
              os.path.join('d', 'x', 'y')
          ],
          expected=[os.path.join('b', 'x'), os.path.join('c', 'x')]),
      param(
          os.path.join('**', '*'),
          files=[
              'a',
              os.path.join('b', 'x'),
              os.path.join('c', 'x'),
              os.path.join('d', 'x', 'y')
          ],
          expected=[
              os.path.join('b', 'x'),
              os.path.join('c', 'x'),
              os.path.join('d', 'x', 'y')
          ]),
  ])
  def test_match_glob(self, pattern, files, expected):
    for filename in files:
      full_path = os.path.join(self.tmpdir, filename)
      dirname = os.path.dirname(full_path)
      if not dirname == full_path:
        # Make sure we don't go outside the tmpdir
        assert os.path.commonprefix([self.tmpdir, full_path]) == self.tmpdir
        try:
          self.fs.mkdirs(dirname)
        except IOError:
          # Directory exists
          pass

      open(full_path, 'a').close()  # create empty file

    # Match both the files in the directory
    full_pattern = os.path.join(self.tmpdir, pattern)
    result = self.fs.match([full_pattern])[0]
    files = [os.path.relpath(f.path, self.tmpdir) for f in result.metadata_list]
    self.assertCountEqual(files, expected)

  def test_match_directory(self):
    result = self.fs.match([self.tmpdir])[0]
    files = [f.path for f in result.metadata_list]
    self.assertEqual(files, [self.tmpdir])

  def test_match_directory_contents(self):
    path1 = os.path.join(self.tmpdir, 'f1')
    path2 = os.path.join(self.tmpdir, 'f2')
    open(path1, 'a').close()
    open(path2, 'a').close()

    result = self.fs.match([os.path.join(self.tmpdir, '*')])[0]
    files = [f.path for f in result.metadata_list]
    self.assertCountEqual(files, [path1, path2])

  def test_match_glob_with_forward_slashes(self):
    # On Windows, listed paths use '\', but a pattern may use '/'.
    self.fs.mkdirs(os.path.join(self.tmpdir, 'data'))
    for name in ['a.txt', 'b.txt', 'c.csv']:
      open(os.path.join(self.tmpdir, 'data', name), 'a').close()

    pattern = self.tmpdir.replace(os.sep, '/') + '/data/*.txt'
    result = self.fs.match([pattern])[0]
    files = [os.path.basename(f.path) for f in result.metadata_list]
    self.assertCountEqual(files, ['a.txt', 'b.txt'])

    with self.tmpdir_as_cwd():
      result = self.fs.match(['data/*.txt'])[0]
      files = [os.path.basename(f.path) for f in result.metadata_list]
      self.assertCountEqual(files, ['a.txt', 'b.txt'])

  @unittest.skipUnless(
      platform.system() == 'Windows', 'Windows path separators')
  def test_match_files_treats_both_separators_alike_on_windows(self):
    file_metas = [
        FileMetadata('C:\\data\\a.txt', 0),
        FileMetadata('C:/data\\b.txt', 0),
        FileMetadata('C:\\data\\c.csv', 0),
        FileMetadata('C:\\data\\sub\\d.txt', 0),
    ]
    for pattern in ['C:/data/*.txt', 'C:\\data\\*.txt', 'C:\\data/*.txt']:
      files = [f.path for f in self.fs.match_files(file_metas, pattern)]
      self.assertEqual(files, ['C:\\data\\a.txt', 'C:/data\\b.txt'], pattern)

  def test_match_relative_glob_in_cwd(self):
    with self.tmpdir_as_cwd():
      open('users.json-00000-of-00002', 'a').close()
      open('users.json-00001-of-00002', 'a').close()
      open('other.txt', 'a').close()
      os.mkdir('subdir')
      open(os.path.join('subdir', 'nested.json'), 'a').close()

      result = self.fs.match(['users.json*'])[0]
      files = [f.path for f in result.metadata_list]
      self.assertCountEqual(
          files, ['users.json-00000-of-00002', 'users.json-00001-of-00002'])

      nested = self.fs.match(['**'])[0]
      nested_files = [f.path for f in nested.metadata_list]
      self.assertCountEqual(
          nested_files,
          [
              'users.json-00000-of-00002',
              'users.json-00001-of-00002',
              'other.txt',
              os.path.join('subdir', 'nested.json'),
          ])

      self.fs.delete(['users.json*'])
      self.assertFalse(self.fs.exists('users.json-00000-of-00002'))
      self.assertTrue(self.fs.exists('other.txt'))

  def test_copy(self):
    path1 = os.path.join(self.tmpdir, 'f1')
    path2 = os.path.join(self.tmpdir, 'f2')
    with open(path1, 'a') as f:
      f.write('Hello')

    self.fs.copy([path1], [path2])
    self.assertTrue(filecmp.cmp(path1, path2))

  def test_copy_error(self):
    path1 = os.path.join(self.tmpdir, 'f1')
    path2 = os.path.join(self.tmpdir, 'f2')
    with self.assertRaisesRegex(BeamIOError,
                                r'^Copy operation failed') as error:
      self.fs.copy([path1], [path2])
    self.assertEqual(
        list(error.exception.exception_details.keys()), [(path1, path2)])

  @parameterized.expand([('file', False), ('directory', True)])
  def test_copy_same_path_preserves_source(self, unused_name, is_directory):
    path = os.path.join(self.tmpdir, 'source')
    if is_directory:
      os.mkdir(path)
      data_path = os.path.join(path, 'data')
    else:
      data_path = path
    with open(data_path, 'w') as output:
      output.write('original data')

    with self.assertRaises(BeamIOError):
      self.fs.copy([path], [path])

    with open(data_path) as source:
      self.assertEqual(source.read(), 'original data')

  def test_copy_equivalent_path_preserves_source(self):
    path = os.path.join(self.tmpdir, 'source')
    alias = os.path.join(self.tmpdir, '.', 'source')
    with open(path, 'w') as output:
      output.write('original data')

    with self.assertRaises(BeamIOError):
      self.fs.copy([path], [alias])

    with open(path) as source:
      self.assertEqual(source.read(), 'original data')

  def test_copy_hard_link_preserves_source(self):
    path = os.path.join(self.tmpdir, 'source')
    alias = os.path.join(self.tmpdir, 'alias')
    with open(path, 'w') as output:
      output.write('original data')
    os.link(path, alias)

    with self.assertRaises(BeamIOError):
      self.fs.copy([path], [alias])

    self.assertTrue(os.path.samefile(path, alias))
    with open(path) as source:
      self.assertEqual(source.read(), 'original data')

  def test_filesystems_copy_same_file_preserves_source(self):
    path = os.path.join(self.tmpdir, 'source')
    with open(path, 'w') as output:
      output.write('original data')

    with self.assertRaises(BeamIOError):
      FileSystems.copy([path], [path])

    with open(path) as source:
      self.assertEqual(source.read(), 'original data')

  @parameterized.expand([('file', False), ('directory', True)])
  def test_copy_missing_source_preserves_destination(
      self, unused_name, is_directory):
    source = os.path.join(self.tmpdir, 'missing')
    destination = os.path.join(self.tmpdir, 'destination')
    if is_directory:
      os.mkdir(destination)
      data_path = os.path.join(destination, 'data')
    else:
      data_path = destination
    with open(data_path, 'w') as output:
      output.write('original data')

    with self.assertRaises(BeamIOError):
      self.fs.copy([source], [destination])

    with open(data_path) as existing:
      self.assertEqual(existing.read(), 'original data')

  def test_copy_overwrites_existing_file(self):
    source = os.path.join(self.tmpdir, 'source')
    destination = os.path.join(self.tmpdir, 'destination')
    with open(source, 'w') as output:
      output.write('new data')
    with open(destination, 'w') as output:
      output.write('old data')

    self.fs.copy([source], [destination])

    with open(destination) as copied:
      self.assertEqual(copied.read(), 'new data')
    with open(source) as original:
      self.assertEqual(original.read(), 'new data')

  def test_copy_self_failure_does_not_skip_other_pairs(self):
    source = os.path.join(self.tmpdir, 'source')
    destination = os.path.join(self.tmpdir, 'destination')
    with open(source, 'w') as output:
      output.write('original data')

    with self.assertRaises(BeamIOError) as error:
      self.fs.copy([source, source], [source, destination])

    self.assertEqual(
        list(error.exception.exception_details), [(source, source)])
    with open(source) as original:
      self.assertEqual(original.read(), 'original data')
    with open(destination) as copied:
      self.assertEqual(copied.read(), 'original data')

  def test_copy_directory(self):
    path_t1 = os.path.join(self.tmpdir, 't1')
    path_t2 = os.path.join(self.tmpdir, 't2')
    self.fs.mkdirs(path_t1)
    self.fs.mkdirs(path_t2)

    path1 = os.path.join(path_t1, 'f1')
    path2 = os.path.join(path_t2, 'f1')
    with open(path1, 'a') as f:
      f.write('Hello')

    self.fs.copy([path_t1], [path_t2])
    self.assertTrue(filecmp.cmp(path1, path2))

  @parameterized.expand([
      ('file', False, False),
      ('directory', True, False),
      ('relative_directory', True, True),
  ])
  def test_copy_to_ancestor_preserves_tree(
      self, unused_name, is_directory, relative):
    root = os.path.join(self.tmpdir, 'tree')
    os.mkdir(root)
    source = os.path.join(root, 'source')
    if is_directory:
      os.mkdir(source)
      data = os.path.join(source, 'data')
    else:
      data = source
    sibling = os.path.join(root, 'sibling')
    with open(data, 'w') as output:
      output.write('source data')
    with open(sibling, 'w') as output:
      output.write('unrelated data')

    with self.tmpdir_as_cwd():
      src = os.path.relpath(source) if relative else source
      dst = os.path.relpath(root) if relative else root
      with self.assertRaises(BeamIOError) as error:
        FileSystems.copy([src], [dst])
    self.assertEqual(list(error.exception.exception_details), [(src, dst)])
    with open(data) as original:
      self.assertEqual(original.read(), 'source data')
    with open(sibling) as untouched:
      self.assertEqual(untouched.read(), 'unrelated data')

  @parameterized.expand(['missing', 'file', 'directory'])
  def test_copy_to_descendant_is_rejected_before_copytree(
      self, destination_kind):
    source = os.path.join(self.tmpdir, 'source')
    os.mkdir(source)
    data = os.path.join(source, 'data')
    with open(data, 'w') as output:
      output.write('source data')
    destination = os.path.join(source, 'child')
    existing = destination
    if destination_kind == 'directory':
      os.mkdir(destination)
      existing = os.path.join(destination, 'keep')
    if destination_kind != 'missing':
      with open(existing, 'w') as output:
        output.write('existing data')

    # Reaching copytree here would recurse into its own output directory.
    with mock.patch.object(
        shutil, 'copytree',
        side_effect=AssertionError('unsafe recursion')) as copy:
      with self.assertRaises(BeamIOError):
        self.fs.copy([source], [destination])
      copy.assert_not_called()
    with open(data) as original:
      self.assertEqual(original.read(), 'source data')
    if destination_kind == 'missing':
      self.assertFalse(os.path.exists(destination))
    else:
      with open(existing) as untouched:
        self.assertEqual(untouched.read(), 'existing data')

  def test_copy_to_ancestor_through_symlink_preserves_tree(self):
    root = os.path.join(self.tmpdir, 'tree')
    os.mkdir(root)
    source = os.path.join(root, 'source')
    os.mkdir(source)
    data = os.path.join(source, 'data')
    with open(data, 'w') as output:
      output.write('source data')
    alias = os.path.join(self.tmpdir, 'alias')
    try:
      os.symlink(root, alias, target_is_directory=True)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Directory symlinks unavailable: %s' % error)
    with self.assertRaises(BeamIOError):
      self.fs.copy([os.path.join(alias, 'source')], [root])
    with open(data) as original:
      self.assertEqual(original.read(), 'source data')

  @parameterized.expand([
      ('file', False, False, ''),
      ('directory', True, False, ''),
      ('aliased_file', False, True, ''),
      ('aliased_directory', True, True, ''),
      ('aliased_nested_file', True, True, 'data'),
      ('aliased_parent_segment', True, True, os.path.join('..', 'neighbor')),
  ])
  def test_copy_source_link_to_ancestor_preserves_entries(
      self, unused_name, is_directory, alias_parent, tail):
    root = os.path.join(self.tmpdir, 'tree')
    os.mkdir(root)
    outside = os.path.join(self.tmpdir, 'outside')
    if is_directory:
      os.mkdir(outside)
      outside_data = os.path.join(outside, 'data')
    else:
      outside_data = outside
    with open(outside_data, 'w') as output:
      output.write('outside data')
    with open(os.path.join(self.tmpdir, 'neighbor'), 'w') as output:
      output.write('neighbor data')
    sibling = os.path.join(root, 'sibling')
    with open(sibling, 'w') as output:
      output.write('unrelated data')
    source = os.path.join(root, 'source')
    parent = root
    try:
      os.symlink(outside, source, target_is_directory=is_directory)
      if alias_parent:
        parent = os.path.join(self.tmpdir, 'alias')
        os.symlink(root, parent, target_is_directory=True)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Symlinks unavailable: %s' % error)
    source_arg = os.path.join(parent, 'source')
    if tail:
      source_arg = os.path.join(source_arg, tail)
    with self.assertRaises(BeamIOError):
      FileSystems.copy([source_arg], [root])
    self.assertTrue(os.path.lexists(source))
    with open(sibling) as untouched:
      self.assertEqual(untouched.read(), 'unrelated data')
    with open(outside_data) as untouched:
      self.assertEqual(untouched.read(), 'outside data')

  def test_copy_to_destination_link_inside_source_is_rejected(self):
    source = os.path.join(self.tmpdir, 'source')
    outside = os.path.join(self.tmpdir, 'outside')
    os.mkdir(source)
    os.mkdir(outside)
    data = os.path.join(source, 'data')
    with open(data, 'w') as output:
      output.write('source data')
    destination = os.path.join(source, 'link')
    try:
      os.symlink(outside, destination, target_is_directory=True)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Directory symlinks unavailable: %s' % error)
    with mock.patch.object(
        shutil, 'rmtree',
        side_effect=AssertionError('unsafe deletion')) as remove:
      with self.assertRaises(BeamIOError):
        FileSystems.copy([source], [destination])
      remove.assert_not_called()
    self.assertTrue(os.path.islink(destination))
    self.assertTrue(os.path.isdir(outside))
    with open(data) as original:
      self.assertEqual(original.read(), 'source data')

  @parameterized.expand([('file', False), ('directory', True)])
  @unittest.skipUnless(
      platform.system() == 'Windows', 'Windows drive-relative paths')
  def test_copy_drive_relative_source_to_ancestor(
      self, unused_name, is_directory):
    root = os.path.join(self.tmpdir, 'tree')
    inner = os.path.join(root, 'inner')
    os.makedirs(inner)
    source = os.path.join(inner, 'source')
    if is_directory:
      os.mkdir(source)
      data = os.path.join(source, 'data')
    else:
      data = source
    with open(data, 'w') as output:
      output.write('source data')
    with self.tmpdir_as_cwd():
      os.chdir(inner)
      drive = os.path.splitdrive(inner)[0]
      with self.assertRaises(BeamIOError):
        self.fs.copy([drive + 'source'], [root])
    with open(data) as original:
      self.assertEqual(original.read(), 'source data')

  @unittest.skipUnless(
      platform.system() == 'Windows', 'Windows drive-relative paths')
  def test_copy_to_drive_relative_descendant_is_rejected(self):
    source = os.path.join(self.tmpdir, 'tree')
    inner = os.path.join(source, 'inner')
    os.makedirs(inner)
    with self.tmpdir_as_cwd():
      os.chdir(inner)
      drive = os.path.splitdrive(inner)[0]
      with mock.patch.object(
          shutil, 'copytree',
          side_effect=AssertionError('unsafe recursion')) as copy:
        with self.assertRaises(BeamIOError):
          self.fs.copy([source], [drive + 'child'])
        copy.assert_not_called()
    self.assertFalse(os.path.exists(os.path.join(inner, 'child')))

  @unittest.skipUnless(
      platform.system() == 'Windows', 'Windows drive-relative paths')
  def test_copy_disjoint_drive_relative_directory(self):
    source = os.path.join(self.tmpdir, 'source')
    destination = os.path.join(self.tmpdir, 'destination')
    os.mkdir(source)
    os.mkdir(destination)
    with open(os.path.join(source, 'data'), 'w') as output:
      output.write('source data')
    with self.tmpdir_as_cwd():
      drive = os.path.splitdrive(self.tmpdir)[0]
      self.fs.copy([drive + 'source'], [destination])
    with open(os.path.join(destination, 'data')) as copied:
      self.assertEqual(copied.read(), 'source data')

  def test_copy_disjoint_directory_with_bytes_paths(self):
    source = os.path.join(self.tmpdir, 'source')
    destination = os.path.join(self.tmpdir, 'destination')
    os.mkdir(source)
    with open(os.path.join(source, 'data'), 'w') as output:
      output.write('source data')
    self.fs.copy([os.fsencode(source)], [os.fsencode(destination)])
    with open(os.path.join(destination, 'data')) as copied:
      self.assertEqual(copied.read(), 'source data')

  @parameterized.expand([
      ('file', False, False),
      ('directory', True, False),
      ('file_chain', False, True),
      ('directory_chain', True, True),
  ])
  def test_copy_link_target_in_destination_preserves_tree(
      self, unused_name, is_directory, chain):
    root = os.path.join(self.tmpdir, 'tree')
    os.mkdir(root)
    target = os.path.join(root, 'target')
    actual = os.path.join(self.tmpdir, 'outside') if chain else target
    if is_directory:
      os.mkdir(actual)
      data = os.path.join(actual, 'data')
    else:
      data = actual
    with open(data, 'w') as output:
      output.write('source data')
    sibling = os.path.join(root, 'sibling')
    with open(sibling, 'w') as output:
      output.write('unrelated data')
    source = os.path.join(self.tmpdir, 'alias')
    try:
      if chain:
        os.symlink(actual, target, target_is_directory=is_directory)
      os.symlink(target, source, target_is_directory=is_directory)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Symlinks unavailable: %s' % error)
    with self.assertRaises(BeamIOError):
      FileSystems.copy([source], [root])
    with open(sibling) as untouched:
      self.assertEqual(untouched.read(), 'unrelated data')
    with open(data) as original:
      self.assertEqual(original.read(), 'source data')
    self.assertTrue(os.path.exists(target))

  def test_copy_destination_link_target_inside_source_is_rejected(self):
    source = os.path.join(self.tmpdir, 'source')
    child = os.path.join(source, 'child')
    os.makedirs(child)
    destination = os.path.join(self.tmpdir, 'alias')
    try:
      os.symlink(child, destination, target_is_directory=True)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Directory symlinks unavailable: %s' % error)
    with mock.patch.object(
        shutil, 'rmtree',
        side_effect=AssertionError('unsafe deletion')) as remove:
      with self.assertRaises(BeamIOError):
        self.fs.copy([source], [destination])
      remove.assert_not_called()
    self.assertTrue(os.path.isdir(child))
    self.assertTrue(os.path.islink(destination))

  def test_copy_disjoint_link_cycle_fails_without_mutating_source(self):
    source = os.path.join(self.tmpdir, 'source')
    os.mkdir(source)
    data = os.path.join(source, 'data')
    with open(data, 'w') as output:
      output.write('source data')
    destination = os.path.join(self.tmpdir, 'cycle')
    try:
      os.symlink(destination, destination, target_is_directory=True)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Directory symlinks unavailable: %s' % error)
    with self.assertRaises(BeamIOError) as error:
      self.fs.copy([source], [destination])
    self.assertIsInstance(
        error.exception.exception_details[(source, destination)], OSError)
    with open(data) as original:
      self.assertEqual(original.read(), 'source data')
    self.assertTrue(os.path.lexists(destination))

  def test_copy_directory_to_dotdot_sibling(self):
    source = os.path.join(self.tmpdir, 'source')
    os.mkdir(source)
    with open(os.path.join(source, 'data'), 'w') as output:
      output.write('source data')
    destination = os.path.join(source, '..', 'neighbor')
    self.fs.copy([source], [destination])
    with open(os.path.join(self.tmpdir, 'neighbor', 'data')) as copied:
      self.assertEqual(copied.read(), 'source data')

  def test_copy_directory_to_symlink_dotdot_sibling(self):
    source = os.path.join(self.tmpdir, 'source')
    outside = os.path.join(self.tmpdir, 'outside')
    target = os.path.join(outside, 'target')
    os.mkdir(source)
    os.makedirs(target)
    with open(os.path.join(target, 'data'), 'w') as output:
      output.write('target data')
    alias = os.path.join(source, 'alias')
    try:
      os.symlink(target, alias, target_is_directory=True)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Directory symlinks unavailable: %s' % error)
    destination = os.path.join(alias, '..', 'neighbor')
    if platform.system() == 'Windows':
      # Ordinary Win32 paths normalize '..' before following the link.
      self.skipTest('POSIX symlink/.. traversal semantics')
    self.fs.copy([source], [destination])
    with open(os.path.join(outside, 'neighbor', 'alias', 'data')) as copied:
      self.assertEqual(copied.read(), 'target data')

  def test_copy_to_broken_link_inside_source_preserves_entries(self):
    source = os.path.join(self.tmpdir, 'source')
    os.mkdir(source)
    data = os.path.join(source, 'data')
    with open(data, 'w') as output:
      output.write('source data')
    child = os.path.join(source, 'missing')
    destination = os.path.join(self.tmpdir, 'alias')
    try:
      os.symlink(child, destination, target_is_directory=True)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Directory symlinks unavailable: %s' % error)
    with self.assertRaises(BeamIOError) as error:
      self.fs.copy([source], [destination])
    self.assertIsInstance(
        error.exception.exception_details[(source, destination)], OSError)
    self.assertTrue(os.path.lexists(destination))
    self.assertFalse(os.path.exists(child))
    with open(data) as original:
      self.assertEqual(original.read(), 'source data')

  def test_copy_with_cyclic_destination_parent_preserves_io_error(self):
    source = os.path.join(self.tmpdir, 'source')
    os.mkdir(source)
    data = os.path.join(source, 'data')
    with open(data, 'w') as output:
      output.write('source data')
    cycle = os.path.join(self.tmpdir, 'cycle')
    try:
      os.symlink(cycle, cycle, target_is_directory=True)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Directory symlinks unavailable: %s' % error)
    destination = os.path.join(cycle, 'child')
    with self.assertRaises(BeamIOError) as error:
      self.fs.copy([source], [destination])
    self.assertIsInstance(
        error.exception.exception_details[(source, destination)], OSError)
    with open(data) as original:
      self.assertEqual(original.read(), 'source data')
    self.assertTrue(os.path.lexists(cycle))

  def test_copy_overlap_failure_does_not_skip_other_pairs(self):
    root = os.path.join(self.tmpdir, 'tree')
    os.mkdir(root)
    source = os.path.join(root, 'source')
    with open(source, 'w') as output:
      output.write('source data')
    other = os.path.join(self.tmpdir, 'other')
    destination = os.path.join(self.tmpdir, 'destination')
    with open(other, 'w') as output:
      output.write('other data')
    with self.assertRaises(BeamIOError) as error:
      self.fs.copy([source, other], [root, destination])
    self.assertEqual(list(error.exception.exception_details), [(source, root)])
    with open(source) as original:
      self.assertEqual(original.read(), 'source data')
    with open(destination) as copied:
      self.assertEqual(copied.read(), 'other data')

  def test_copy_sibling_prefix_is_not_an_ancestor(self):
    source = os.path.join(self.tmpdir, 'source')
    destination = os.path.join(self.tmpdir, 'source-copy')
    os.mkdir(source)
    os.mkdir(destination)
    with open(os.path.join(source, 'data'), 'w') as output:
      output.write('source data')
    with open(os.path.join(destination, 'old'), 'w') as output:
      output.write('old destination')
    self.fs.copy([source], [destination])
    with open(os.path.join(destination, 'data')) as copied:
      self.assertEqual(copied.read(), 'source data')
    self.assertFalse(os.path.exists(os.path.join(destination, 'old')))

  def test_copy_directory_creates_missing_destination_parents(self):
    source = os.path.join(self.tmpdir, 'source')
    destination = os.path.join(self.tmpdir, 'missing', 'destination')
    os.mkdir(source)
    with open(os.path.join(source, 'data'), 'w') as output:
      output.write('source data')
    self.fs.copy([source], [destination])
    with open(os.path.join(destination, 'data')) as copied:
      self.assertEqual(copied.read(), 'source data')

  def test_rename(self):
    path1 = os.path.join(self.tmpdir, 'f1')
    path2 = os.path.join(self.tmpdir, 'f2')
    with open(path1, 'a') as f:
      f.write('Hello')

    self.fs.rename([path1], [path2])
    self.assertTrue(self.fs.exists(path2))
    self.assertFalse(self.fs.exists(path1))

  def test_rename_error(self):
    path1 = os.path.join(self.tmpdir, 'f1')
    path2 = os.path.join(self.tmpdir, 'f2')
    with self.assertRaisesRegex(BeamIOError,
                                r'^Rename operation failed') as error:
      self.fs.rename([path1], [path2])
    self.assertEqual(
        list(error.exception.exception_details.keys()), [(path1, path2)])

  def test_rename_directory(self):
    path_t1 = os.path.join(self.tmpdir, 't1')
    path_t2 = os.path.join(self.tmpdir, 't2')
    self.fs.mkdirs(path_t1)

    path1 = os.path.join(path_t1, 'f1')
    path2 = os.path.join(path_t2, 'f1')
    with open(path1, 'a') as f:
      f.write('Hello')

    self.fs.rename([path_t1], [path_t2])
    self.assertTrue(self.fs.exists(path_t2))
    self.assertFalse(self.fs.exists(path_t1))
    self.assertTrue(self.fs.exists(path2))
    self.assertFalse(self.fs.exists(path1))

  def test_exists(self):
    path1 = os.path.join(self.tmpdir, 'f1')
    path2 = os.path.join(self.tmpdir, 'f2')
    with open(path1, 'a') as f:
      f.write('Hello')
    self.assertTrue(self.fs.exists(path1))
    self.assertFalse(self.fs.exists(path2))

  def test_checksum(self):
    path1 = os.path.join(self.tmpdir, 'f1')
    path2 = os.path.join(self.tmpdir, 'f2')
    with open(path1, 'a') as f:
      f.write('Hello')
    with open(path2, 'a') as f:
      f.write('foo')
    # tests that localfilesystem checksum returns file size
    checksum1 = self.fs.checksum(path1)
    checksum2 = self.fs.checksum(path2)
    self.assertEqual(checksum1, str(5))
    self.assertEqual(checksum2, str(3))
    # tests that fs.checksum and str(fs.size) are consistent
    self.assertEqual(checksum1, str(self.fs.size(path1)))
    self.assertEqual(checksum2, str(self.fs.size(path2)))

  def make_tree(self, path, value, expected_leaf_count=None):
    """Create a file+directory structure from a simple dict-based DSL

    :param path: root path to create directories+files under
    :param value: a specification of what ``path`` should contain: ``None`` to
     make it an empty directory, a string literal to make it a file with those
      contents, and a ``dict`` to make it a non-empty directory and recurse
    :param expected_leaf_count: only be set at the top of a recursive call
     stack; after the whole tree has been created, verify the presence and
     number of all files+directories, as a sanity check
    """
    if value is None:
      # empty directory
      os.makedirs(path)
    elif isinstance(value, str):
      # file with string-literal contents
      dir = os.path.dirname(path)
      if not os.path.exists(dir):
        os.makedirs(dir)
      with open(path, 'a') as f:
        f.write(value)
    elif isinstance(value, dict):
      # recurse to create a subdirectory tree
      for basename, v in value.items():
        self.make_tree(os.path.join(path, basename), v)
    else:
      raise Exception('Unexpected value in tempdir tree: %s' % value)

    if expected_leaf_count is not None:
      self.assertEqual(self.check_tree(path, value), expected_leaf_count)

  def check_tree(self, path, value, expected_leaf_count=None):
    """Verify a directory+file structure according to the rules described in
    ``make_tree``

    :param path: path to check under
    :param value: DSL-representation of expected files+directories under
    ``path``
    :return: number of leaf files/directories that were verified
    """
    actual_leaf_count = None
    if value is None:
      # empty directory
      self.assertTrue(os.path.exists(path), msg=path)
      self.assertEqual(os.listdir(path), [])
      actual_leaf_count = 1
    elif isinstance(value, str):
      # file with string-literal contents
      with open(path, 'r') as f:
        self.assertEqual(f.read(), value, msg=path)

      actual_leaf_count = 1
    elif isinstance(value, dict):
      # recurse to check subdirectory tree
      actual_leaf_count = sum([
          self.check_tree(os.path.join(path, basename), v)
          for basename, v in value.items()
      ])
    else:
      raise Exception('Unexpected value in tempdir tree: %s' % value)

    if expected_leaf_count is not None:
      self.assertEqual(actual_leaf_count, expected_leaf_count)

    return actual_leaf_count

  _test_tree = {
      'path1': '111',
      'path2': {
          '2': '222', 'emptydir': None
      },
      'aaa': {
          'b1': 'b1', 'b2': None, 'bbb': {
              'ccc': {
                  'ddd': 'DDD'
              }
          }, 'c': None
      }
  }

  def test_delete_globs(self):
    dir = os.path.join(self.tmpdir, 'dir')
    self.make_tree(dir, self._test_tree, expected_leaf_count=7)

    self.fs.delete([os.path.join(dir, 'path*'), os.path.join(dir, 'aaa', 'b*')])

    # One empty nested directory is left
    self.check_tree(dir, {'aaa': {'c': None}}, expected_leaf_count=1)

  def test_recursive_delete(self):
    dir = os.path.join(self.tmpdir, 'dir')
    self.make_tree(dir, self._test_tree, expected_leaf_count=7)

    self.fs.delete([dir])

    self.check_tree(self.tmpdir, {'': None}, expected_leaf_count=1)

  def test_delete_glob_errors(self):
    dir = os.path.join(self.tmpdir, 'dir')
    self.make_tree(dir, self._test_tree, expected_leaf_count=7)

    with self.assertRaisesRegex(BeamIOError,
                                r'^Delete operation failed') as error:
      self.fs.delete([
          os.path.join(dir, 'path*'),
          os.path.join(dir, 'aaa', 'b*'),
          os.path.join(dir, 'aaa', 'd*')  # doesn't match anything, will raise
      ])

    self.check_tree(dir, {'aaa': {'c': None}}, expected_leaf_count=1)

    self.assertEqual(
        list(error.exception.exception_details.keys()),
        [os.path.join(dir, 'aaa', 'd*')])

    with self.assertRaisesRegex(BeamIOError,
                                r'^Delete operation failed') as error:
      self.fs.delete([
          os.path.join(dir, 'path*')  # doesn't match anything, will raise
      ])

    self.check_tree(dir, {'aaa': {'c': None}}, expected_leaf_count=1)

    self.assertEqual(
        list(error.exception.exception_details.keys()),
        [os.path.join(dir, 'path*')])

  def test_delete(self):
    path1 = os.path.join(self.tmpdir, 'f1')

    with open(path1, 'a') as f:
      f.write('Hello')

    self.assertTrue(self.fs.exists(path1))
    self.fs.delete([path1])
    self.assertFalse(self.fs.exists(path1))

  def test_delete_error(self):
    path1 = os.path.join(self.tmpdir, 'f1')
    with self.assertRaisesRegex(BeamIOError,
                                r'^Delete operation failed') as error:
      self.fs.delete([path1])
    self.assertEqual(list(error.exception.exception_details.keys()), [path1])


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
