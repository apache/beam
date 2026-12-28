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
import errno
import filecmp
import logging
import os
import platform
import shutil
import stat
import tempfile
import unittest
import uuid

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
    tree = {
        'source': {
            'data': 'source data'
        } if is_directory else 'source data',
        'sibling': 'unrelated data'
    }
    root = os.path.join(self.tmpdir, 'tree')
    self.make_tree(root, tree)
    source = os.path.join(root, 'source')
    with self.tmpdir_as_cwd():
      src = os.path.relpath(source) if relative else source
      dst = os.path.relpath(root) if relative else root
      with self.assertRaises(BeamIOError) as error:
        FileSystems.copy([src], [dst])
    self.assertEqual(list(error.exception.exception_details), [(src, dst)])
    self.check_tree(root, tree)

  @parameterized.expand(['missing', 'file', 'directory'])
  def test_copy_to_descendant_preserves_tree(self, destination_kind):
    tree = {'data': 'source data'}
    if destination_kind != 'missing':
      tree['child'] = (
          'existing data' if destination_kind == 'file' else {
              'keep': 'existing data'
          })
    source = os.path.join(self.tmpdir, 'source')
    self.make_tree(source, tree)
    destination = os.path.join(source, 'child')
    # Prevent runaway recursion if the containment guard regresses.
    with mock.patch.object(shutil, 'copytree', side_effect=AssertionError):
      with self.assertRaises(BeamIOError) as error:
        FileSystems.copy([source], [destination])
    self.assertIsInstance(
        error.exception.exception_details[(source, destination)], OSError)
    self.check_tree(source, tree)
    if destination_kind == 'missing':
      self.assertFalse(os.path.exists(destination))

  @parameterized.expand([('file', False), ('directory', True)])
  def test_copy_resolved_source_survives_destination_removal(
      self, unused_name, is_directory):
    outside = os.path.join(self.tmpdir, 'outside')
    tree = {'data': 'source data'} if is_directory else 'source data'
    self.make_tree(outside, tree)
    destination = os.path.join(self.tmpdir, 'destination')
    self.make_tree(destination, {'old': 'old data'})
    source = os.path.join(destination, 'source')
    try:
      os.symlink(outside, source, target_is_directory=is_directory)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Symlinks unavailable: %s' % error)
    FileSystems.copy([source], [destination])
    self.check_tree(outside, tree)
    self.check_tree(destination, tree)

  @parameterized.expand(['source', 'destination'])
  def test_copy_overlapping_symlink_targets_preserves_tree(self, alias_side):
    root = os.path.join(self.tmpdir, 'tree')
    tree = {'child': {'data': 'source data'}, 'sibling': 'unrelated data'}
    self.make_tree(root, tree)
    alias = os.path.join(self.tmpdir, 'alias')
    try:
      os.symlink(os.path.join(root, 'child'), alias, target_is_directory=True)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Directory symlinks unavailable: %s' % error)
    source, destination = ((alias, root) if alias_side == 'source'
                           else (root, alias))
    with self.assertRaises(BeamIOError):
      FileSystems.copy([source], [destination])
    self.check_tree(root, tree)
    self.assertTrue(os.path.islink(alias))

  def test_copy_to_link_entry_inside_source_preserves_tree(self):
    source = os.path.join(self.tmpdir, 'source')
    tree = {'data': 'source data'}
    self.make_tree(source, tree)
    outside = os.path.join(self.tmpdir, 'outside')
    self.make_tree(outside, 'outside data')
    destination = os.path.join(source, 'child')
    try:
      os.symlink(outside, destination)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Symlinks unavailable: %s' % error)
    # Removing the link would turn the output into a real source subdirectory.
    with mock.patch.object(shutil, 'copytree', side_effect=AssertionError):
      with self.assertRaises(BeamIOError) as error:
        FileSystems.copy([source], [destination])
    self.assertIsInstance(
        error.exception.exception_details[(source, destination)], OSError)
    self.assertTrue(os.path.islink(destination))
    self.check_tree(source, tree)
    self.check_tree(outside, 'outside data')

  @parameterized.expand([
      'bytes',
      'mixed_bytes_source',
      'mixed_bytes_destination',
      'dotdot',
      'drive_relative',
      'missing_parents',
  ])
  def test_copy_disjoint_directories(self, path_kind):
    if path_kind == 'drive_relative' and platform.system() != 'Windows':
      self.skipTest('Windows drive-relative paths')
    source = os.path.join(self.tmpdir, 'source')
    destination = os.path.join(self.tmpdir, 'source-copy')
    tree = {'data': 'source data'}
    self.make_tree(source, tree)
    self.make_tree(destination, {'old': 'old data'})
    src, dst = source, destination
    if path_kind in ('bytes', 'mixed_bytes_source'):
      src = os.fsencode(src)
    if path_kind in ('bytes', 'mixed_bytes_destination'):
      dst = os.fsencode(dst)
    if path_kind == 'dotdot':
      dst = os.path.join(source, '..', 'source-copy')
    elif path_kind == 'drive_relative':
      src = os.path.splitdrive(source)[0] + 'source'
    elif path_kind == 'missing_parents':
      dst = destination = os.path.join(self.tmpdir, 'missing', 'destination')
    with self.tmpdir_as_cwd():
      self.fs.copy([src], [dst])
    self.check_tree(source, tree)
    self.check_tree(destination, tree)
    self.assertFalse(os.path.exists(os.path.join(destination, 'old')))

  @unittest.skipUnless(
      platform.system() == 'Windows', 'Windows drive-relative paths')
  def test_copy_drive_relative_source_to_ancestor(self):
    root = os.path.join(self.tmpdir, 'tree')
    tree = {'inner': {'data': 'source data'}}
    self.make_tree(root, tree)
    with self.tmpdir_as_cwd():
      os.chdir(root)
      source = os.path.splitdrive(root)[0] + 'inner'
      with self.assertRaises(BeamIOError):
        FileSystems.copy([source], [root])
    self.check_tree(root, tree)

  @parameterized.expand(['leaf', 'parent'])
  def test_copy_cyclic_destination_preserves_source(self, cycle_kind):
    source = os.path.join(self.tmpdir, 'source')
    tree = {'data': 'source data'}
    self.make_tree(source, tree)
    cycle = os.path.join(self.tmpdir, 'cycle')
    try:
      os.symlink(cycle, cycle, target_is_directory=True)
    except (OSError, NotImplementedError) as error:
      self.skipTest('Directory symlinks unavailable: %s' % error)
    destination = cycle if cycle_kind == 'leaf' else os.path.join(
        cycle, 'child')
    with self.assertRaises(BeamIOError) as error:
      FileSystems.copy([source], [destination])
    self.assertIsInstance(
        error.exception.exception_details[(source, destination)], OSError)
    self.check_tree(source, tree)
    self.assertTrue(os.path.lexists(cycle))

  def test_copy_overlap_failure_does_not_skip_other_pairs(self):
    root = os.path.join(self.tmpdir, 'tree')
    self.make_tree(root, {'source': 'source data'})
    source = os.path.join(root, 'source')
    other = os.path.join(self.tmpdir, 'other')
    self.make_tree(other, 'other data')
    destination = os.path.join(self.tmpdir, 'destination')
    with self.assertRaises(BeamIOError) as error:
      FileSystems.copy([source, other], [root, destination])
    self.assertEqual(list(error.exception.exception_details), [(source, root)])
    self.check_tree(source, 'source data')
    self.check_tree(destination, 'other data')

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

  def test_rename_overwrites_existing_file(self):
    path1 = os.path.join(self.tmpdir, 'f1')
    path2 = os.path.join(self.tmpdir, 'f2')
    self._write_file(path1, 'new')
    self._write_file(path2, 'old')

    self.fs.rename([path1], [path2])
    self.assertEqual(self._read_file(path2), 'new')
    self.assertFalse(self.fs.exists(path1))

  def test_rename_across_filesystems(self):
    source, destination = self._files_on_two_filesystems()

    with self._separate_filesystems():
      self.fs.rename([source], [destination])
    self.assertEqual(self._read_file(destination), 'new')
    self.assertFalse(self.fs.exists(source))
    self.assertEqual(os.listdir(os.path.dirname(destination)), ['f'])

  def test_rename_across_filesystems_new_destination(self):
    source, destination = self._files_on_two_filesystems()
    os.remove(destination)

    with self._separate_filesystems():
      self.fs.rename([source], [destination])
    self.assertEqual(self._read_file(destination), 'new')
    self.assertFalse(self.fs.exists(source))
    self.assertEqual(os.listdir(os.path.dirname(destination)), ['f'])

  @unittest.skipIf(os.name == 'nt', 'Windows has no such permissions')
  def test_rename_across_filesystems_permissions(self):
    source, destination = self._files_on_two_filesystems()
    os.chmod(source, 0o640)
    modes_during_copy = []
    real_copy = shutil.copy2

    def copy(source, target, **kwargs):
      modes_during_copy.append(stat.S_IMODE(os.stat(target).st_mode))
      real_copy(source, target, **kwargs)

    with self._separate_filesystems():
      with mock.patch.object(shutil, 'copy2', side_effect=copy):
        self.fs.rename([source], [destination])
    self.assertEqual(modes_during_copy, [0o600])
    self.assertEqual(stat.S_IMODE(os.stat(destination).st_mode), 0o640)

  def test_rename_across_filesystems_failed_copy(self):
    source, destination = self._files_on_two_filesystems()

    def partial_copy(unused_source, target, **unused_kwargs):
      self._write_file(target, 'n')
      raise OSError(errno.ENOSPC, 'No space left on device')

    with self._separate_filesystems():
      with mock.patch.object(shutil, 'copy2', side_effect=partial_copy):
        with self.assertRaisesRegex(BeamIOError, 'No space left on device'):
          self.fs.rename([source], [destination])
    self._assert_not_renamed(source, destination)

  def test_rename_across_filesystems_interrupted_copy(self):
    source, destination = self._files_on_two_filesystems()

    def interrupted_copy(unused_source, target, **unused_kwargs):
      self._write_file(target, 'n')
      raise KeyboardInterrupt

    with self._separate_filesystems():
      with mock.patch.object(shutil, 'copy2', side_effect=interrupted_copy):
        with self.assertRaises(KeyboardInterrupt):
          self.fs.rename([source], [destination])
    self._assert_not_renamed(source, destination)

  def test_rename_across_filesystems_failed_replace(self):
    source, destination = self._files_on_two_filesystems()

    with self._separate_filesystems(OSError(errno.EIO, 'Replace failed')):
      with self.assertRaisesRegex(BeamIOError, 'Replace failed'):
        self.fs.rename([source], [destination])
    self._assert_not_renamed(source, destination)

  def test_rename_across_filesystems_failed_cleanup(self):
    source, destination = self._files_on_two_filesystems()

    with self._separate_filesystems(OSError(errno.EIO, 'Replace failed')):
      with mock.patch.object(os, 'remove', side_effect=OSError('Not removed')):
        with self.assertRaisesRegex(BeamIOError, 'Replace failed'):
          self.fs.rename([source], [destination])
    self.assertEqual(self._read_file(source), 'new')
    self.assertEqual(self._read_file(destination), 'old')

  def test_rename_across_filesystems_failed_source_removal(self):
    source, destination = self._files_on_two_filesystems()

    with self._separate_filesystems():
      with mock.patch.object(os, 'remove', side_effect=OSError('Not removed')):
        with self.assertRaisesRegex(BeamIOError, 'Not removed'):
          self.fs.rename([source], [destination])
    self.assertEqual(self._read_file(source), 'new')
    self.assertEqual(self._read_file(destination), 'new')

  def test_rename_across_filesystems_same_file(self):
    _, destination = self._files_on_two_filesystems()
    # Another path to the same file, as with two mounts of one directory.
    source = os.path.join(self.tmpdir, 'fs1', '..', 'fs2', 'f')

    with self._separate_filesystems():
      self.fs.rename([source], [destination])
    self.assertEqual(self._read_file(destination), 'old')

  def test_rename_across_filesystems_without_file_ids(self):
    source, destination = self._files_on_two_filesystems()
    real_lstat = os.lstat

    def lstat(path, **kwargs):
      result = list(real_lstat(path, **kwargs))
      result[stat.ST_INO] = result[stat.ST_DEV] = 0
      return os.stat_result(result)

    with self._separate_filesystems():
      with mock.patch.object(os, 'lstat', side_effect=lstat):
        self.fs.rename([source], [destination])
    self.assertEqual(self._read_file(destination), 'new')
    self.assertFalse(self.fs.exists(source))

  @unittest.skipIf(os.name == 'nt', 'Windows cannot remove such files')
  def test_rename_across_filesystems_read_only_source(self):
    source, destination = self._files_on_two_filesystems()
    os.chmod(source, stat.S_IREAD)

    with self._separate_filesystems():
      self.fs.rename([source], [destination])
    self.assertEqual(self._read_file(destination), 'new')
    self.assertFalse(self.fs.exists(source))

  def test_rename_across_filesystems_read_only_source_on_windows(self):
    source, destination = self._files_on_two_filesystems()
    os.chmod(source, stat.S_IREAD)

    try:
      with self._separate_filesystems(), mock.patch.object(os, 'name', 'nt'):
        with self.assertRaisesRegex(BeamIOError, 'cross-device link'):
          self.fs.rename([source], [destination])
      self._assert_not_renamed(source, destination)
    finally:
      # Let tearDown remove it.
      os.chmod(source, stat.S_IWRITE | stat.S_IREAD)

  def test_rename_across_filesystems_bytes_paths(self):
    source, destination = self._files_on_two_filesystems()

    with self._separate_filesystems():
      self.fs.rename([os.fsencode(source)], [os.fsencode(destination)])
    self.assertEqual(self._read_file(destination), 'new')
    self.assertFalse(self.fs.exists(source))

  def test_rename_across_filesystems_long_file_name(self):
    source, destination = self._files_on_two_filesystems()
    destination = os.path.join(os.path.dirname(destination), 'n' * 250)
    copied_to = []
    real_copy = shutil.copy2

    def copy(source, target, **kwargs):
      copied_to.append(os.path.basename(target))
      real_copy(source, target, **kwargs)

    # The destination itself can be too long for Windows, so don't create it.
    with self._separate_filesystems(OSError('Replace failed')):
      with mock.patch.object(shutil, 'copy2', side_effect=copy):
        with self.assertRaisesRegex(BeamIOError, 'Replace failed'):
          self.fs.rename([source], [destination])
    self.assertEqual(len(copied_to), 1)
    self.assertLess(len(copied_to[0]), 50)

  def test_rename_across_filesystems_symlink(self):
    source, destination = self._files_on_two_filesystems()
    link = os.path.join(self.tmpdir, 'fs1', 'link')
    try:
      os.symlink(source, link)
    except (NotImplementedError, OSError):
      self.skipTest('Symlinks are unavailable')

    with self._separate_filesystems():
      with self.assertRaisesRegex(BeamIOError, 'cross-device link'):
        self.fs.rename([link], [destination])
    self.assertTrue(os.path.islink(link))
    self._assert_not_renamed(source, destination)

  def test_rename_across_filesystems_symlink_destination(self):
    source, destination = self._files_on_two_filesystems()
    targets = [source]
    if os.name != 'nt':
      # Windows can't replace a symlink to a directory.
      targets.append(os.path.dirname(source))

    for target in targets:
      with self.subTest(target=target):
        self._write_file(source, 'new')
        os.remove(destination)
        try:
          os.symlink(target, destination)
        except (NotImplementedError, OSError):
          self.skipTest('Symlinks are unavailable')

        with self._separate_filesystems():
          self.fs.rename([source], [destination])
        self.assertFalse(os.path.islink(destination))
        self.assertEqual(self._read_file(destination), 'new')
        self.assertFalse(self.fs.exists(source))

  def test_rename_across_filesystems_keeps_existing_temp_file(self):
    source, destination = self._files_on_two_filesystems()
    existing = os.path.join(os.path.dirname(destination), '.taken.tmp')
    self._write_file(existing, 'existing')

    with self._separate_filesystems():
      with mock.patch.object(uuid, 'uuid4',
                             return_value=mock.Mock(hex='taken')):
        with self.assertRaisesRegex(BeamIOError, 'File exists'):
          self.fs.rename([source], [destination])
    self.assertEqual(self._read_file(existing), 'existing')
    self.assertEqual(self._read_file(source), 'new')
    self.assertEqual(self._read_file(destination), 'old')

  def test_rename_across_filesystems_does_not_copy(self):
    source, destination = self._files_on_two_filesystems()
    source_dir, destination_dir = map(os.path.dirname, (source, destination))
    new_path = os.path.join(destination_dir, 'new')

    for paths, message in [
        ((source_dir, new_path), 'cross-device link'),
        ((source, destination_dir), 'directory'),
        ((source, os.path.join(destination_dir, '')), 'directory'),
    ]:
      with self.subTest(paths=paths):
        with self._separate_filesystems():
          with mock.patch.object(shutil, 'copy2') as copy:
            with self.assertRaisesRegex(BeamIOError, message):
              self.fs.rename([paths[0]], [paths[1]])
        copy.assert_not_called()
    self._assert_not_renamed(source, destination)

  def test_rename_other_error_does_not_copy(self):
    source, destination = self._files_on_two_filesystems()

    with mock.patch.object(os,
                           'replace',
                           side_effect=OSError(errno.EACCES, 'Not allowed')):
      with mock.patch.object(shutil, 'copy2') as copy:
        with self.assertRaisesRegex(BeamIOError, 'Not allowed'):
          self.fs.rename([source], [destination])
    copy.assert_not_called()
    self._assert_not_renamed(source, destination)

  def _assert_not_renamed(self, source, destination):
    self.assertEqual(self._read_file(source), 'new')
    self.assertEqual(self._read_file(destination), 'old')
    self.assertEqual(os.listdir(os.path.dirname(destination)), ['f'])

  def _write_file(self, path, content):
    with open(path, 'w') as f:
      f.write(content)

  def _read_file(self, path):
    with open(path) as f:
      return f.read()

  def _files_on_two_filesystems(self):
    """Returns a new source file and an existing destination to overwrite."""
    source = os.path.join(self.tmpdir, 'fs1', 'f')
    destination = os.path.join(self.tmpdir, 'fs2', 'f')
    self.fs.mkdirs(os.path.dirname(source))
    self.fs.mkdirs(os.path.dirname(destination))
    self._write_file(source, 'new')
    self._write_file(destination, 'old')
    return source, destination

  def _separate_filesystems(self, replace_error=None):
    """Makes os.replace treat each directory as a separate filesystem.

    Within a directory, it raises replace_error if that is set.
    """
    real_replace = os.replace

    def replace(source, destination):
      if os.path.dirname(source) != os.path.dirname(destination):
        raise OSError(errno.EXDEV, 'Invalid cross-device link')
      if replace_error:
        raise replace_error
      real_replace(source, destination)

    return mock.patch.object(os, 'replace', side_effect=replace)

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
