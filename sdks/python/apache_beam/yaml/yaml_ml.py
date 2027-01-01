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

"""This module defines yaml wrappings for some ML transforms."""
import inspect
import logging
import pkgutil
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from importlib import import_module
from typing import Any
from typing import Optional
from typing import Union

import apache_beam as beam
from apache_beam.io.filesystems import FileSystems
from apache_beam.ml.inference import RunInference
from apache_beam.ml.inference.base import KeyedModelHandler
from apache_beam.ml.inference.base import ModelHandler
from apache_beam.ml.inference.base import PredictionResult
from apache_beam.typehints import typehints
from apache_beam.typehints.row_type import RowTypeConstraint
from apache_beam.typehints.schemas import named_fields_from_element_type
from apache_beam.utils import python_callable
from apache_beam.yaml import options
from apache_beam.yaml.yaml_utils import SafeLineLoader


def _list_submodules(package):
  """
  Lists all submodules within a given package.
  """
  submodules = []
  skip_modules = ['base', 'handlers', 'test', 'utils']
  for _, module_name, _ in pkgutil.walk_packages(
      package.__path__, package.__name__ + '.'):
    if any(skip_name in module_name for skip_name in skip_modules):
      continue
    submodules.append(module_name)
  return submodules


_transform_constructors = {}
try:
  from apache_beam.ml.transforms.base import MLTransform

  # Load all available ML Transform modules
  for module_name in _list_submodules(beam.ml.transforms):
    try:
      module = import_module(module_name)
      _transform_constructors |= module.__dict__
    except ImportError as e:
      logging.warning(
          'Could not load ML transform module %s: %s.  Please '
          'install the necessary module dependencies',
          module_name,
          e)
except ImportError:
  MLTransform = None  # type: ignore

_TYPE_MAP: dict[str, Any] = {
    'str': str,
    'string': str,
    'int': int,
    'integer': int,
    'float': float,
    'double': float,
    'number': float,
    'bool': bool,
    'boolean': bool,
    'bytes': bytes,
    'any': Any,
}

_MODEL_HANDLER_BASE_KWARGS = frozenset({
    'min_batch_size',
    'max_batch_size',
    'max_batch_duration_secs',
    'max_batch_weight',
    'element_size_fn',
    'batch_length_fn',
    'batch_bucket_boundaries',
    'batch_key_fn',
    'batch_key_num_shards',
    'large_model',
    'model_copies',
    'env_vars',
})


def _extract_model_handler_kwargs(kwargs: Mapping[str, Any]) -> dict[str, Any]:
  return {k: v for k, v in kwargs.items() if k in _MODEL_HANDLER_BASE_KWARGS}


def _parse_type_spec(spec: Any) -> Any:
  if spec is None:
    return Any
  spec = SafeLineLoader.strip_metadata(spec)
  if isinstance(spec, type) or spec is Any:
    return spec
  if isinstance(spec, str):
    key = spec.lower()
    if key not in _TYPE_MAP:
      raise ValueError(
          f"Unsupported output_type specification: {spec!r}. "
          f"Supported types: {sorted(_TYPE_MAP)}.")
    return _TYPE_MAP[key]
  if isinstance(spec, Mapping):
    fields = [(str(k), _parse_type_spec(v)) for k, v in spec.items()]
    return RowTypeConstraint.from_fields(fields)
  raise ValueError(f"Unsupported output_type specification: {spec!r}.")


def _to_python_scalar(val: Any) -> Any:
  if (hasattr(val, 'item') and callable(val.item) and
      getattr(val, 'ndim', 0) == 0):
    try:
      return val.item()
    except Exception:
      pass
  if hasattr(val, 'tolist') and callable(val.tolist):
    try:
      return val.tolist()
    except Exception:
      pass
  return val


def _convert_value(val: Any, convert_mappings: bool = True) -> Any:
  if isinstance(val, Mapping):
    if convert_mappings:
      return beam.Row(
          **{
              str(k): _convert_value(v, convert_mappings=True)
              for k, v in val.items()
          })
    return {
        k: _convert_value(v, convert_mappings=False)
        for k, v in val.items()
    }
  if isinstance(val, beam.Row):
    return beam.Row(
        **{
            k: _convert_value(v, convert_mappings=convert_mappings)
            for k, v in val._asdict().items()
        })
  if isinstance(val, list):
    return [_convert_value(v, convert_mappings=convert_mappings) for v in val]
  if isinstance(val, tuple):
    if hasattr(val, '_asdict') and not isinstance(val, PredictionResult):
      return type(val)(
          *(_convert_value(v, convert_mappings=convert_mappings) for v in val))
    if not hasattr(val, '_asdict'):
      return tuple(
          _convert_value(v, convert_mappings=convert_mappings) for v in val)
  return _to_python_scalar(val)


class _FunctionModelHandler(ModelHandler[Any, Any, Any]):
  """ModelHandler backed by user-supplied load_model_fn and inference_fn."""
  def __init__(
      self,
      inference_fn: Callable[..., Any],
      load_model_fn: Optional[Callable[[], Any]] = None,
      **kwargs):
    super().__init__(**kwargs)
    self._inference_fn = inference_fn
    self._load_model_fn = load_model_fn
    self._sig_info: Optional[tuple[int, int, bool]] = None

  def _get_sig_info(self) -> tuple[int, int, bool]:
    if self._sig_info is not None:
      return self._sig_info
    try:
      target = getattr(self._inference_fn, '_callable', self._inference_fn)
      sig = inspect.signature(target)
      params = list(sig.parameters.values())
      has_varargs = any(
          p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)
      positional = [
          p for p in params if p.kind in (
              inspect.Parameter.POSITIONAL_ONLY,
              inspect.Parameter.POSITIONAL_OR_KEYWORD)
      ]
      required = sum(
          1 for p in positional if p.default is inspect.Parameter.empty)
      self._sig_info = (required, len(positional), has_varargs)
      return self._sig_info
    except Exception:
      self._sig_info = (3, 3, True)
      return self._sig_info

  def load_model(self) -> Any:
    if self._load_model_fn is not None:
      return self._load_model_fn()
    return None

  def run_inference(
      self,
      batch: Sequence[Any],
      model: Any,
      inference_args: Optional[dict[str, Any]] = None) -> Iterable[Any]:
    required, total, has_varargs = self._get_sig_info()
    if self._load_model_fn is not None:
      if not has_varargs and total < 2:
        raise ValueError(
            "When 'load_model_fn' is provided, 'inference_fn' must accept at "
            "least 2 positional arguments: (batch, model[, inference_args]).")
      if has_varargs or required >= 3 or (total >= 3 and
                                          inference_args is not None):
        return self._inference_fn(batch, model, inference_args)
      return self._inference_fn(batch, model)
    if has_varargs or required >= 2:
      if has_varargs or required >= 3 or (total >= 3 and
                                          inference_args is not None):
        return self._inference_fn(batch, model, inference_args)
      return self._inference_fn(batch, model)
    return [self._inference_fn(item) for item in batch]


class _LazyYamlModelHandler(ModelHandler[Any, Any, Any]):
  """Defers heavy ModelHandler instantiation and imports to worker setup()."""
  def __init__(
      self,
      handler_factory: Callable[[], ModelHandler[Any, Any, Any]],
      *,
      min_batch_size: Optional[int] = None,
      max_batch_size: Optional[int] = None,
      max_batch_duration_secs: Optional[int] = None,
      large_model: bool = False,
      model_copies: Optional[int] = None,
      **kwargs):
    super().__init__(
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
        max_batch_duration_secs=max_batch_duration_secs,
        large_model=large_model,
        model_copies=model_copies,
        **kwargs)
    self._handler_factory = handler_factory
    self._underlying: Optional[ModelHandler[Any, Any, Any]] = None
    self._validated_inference_args = False
    self._pending_model_path: Optional[str] = None
    self._has_pending_model_path = False

  def _get_underlying(self) -> ModelHandler[Any, Any, Any]:
    if self._underlying is None:
      super().set_environment_vars()
      self._underlying = self._handler_factory()
      self._underlying.set_environment_vars()
      if self._model_identifier is not None and hasattr(self._underlying,
                                                        'set_model_identifier'):
        self._underlying.set_model_identifier(self._model_identifier)
      if self._has_pending_model_path:
        self._underlying.update_model_path(model_path=self._pending_model_path)
    return self._underlying

  def set_environment_vars(self):
    super().set_environment_vars()
    self._get_underlying().set_environment_vars()

  def get_metrics_namespace(self) -> str:
    return self._get_underlying().get_metrics_namespace()

  def get_num_bytes(self, batch: Sequence[Any]) -> int:
    return self._get_underlying().get_num_bytes(batch)

  def update_model_path(self, model_path: Optional[str] = None):
    self._pending_model_path = model_path
    self._has_pending_model_path = True
    self._get_underlying().update_model_path(model_path=model_path)

  def update_model_paths(self, model: Any, model_paths: Optional[Any] = None):
    if hasattr(self._get_underlying(), 'update_model_paths'):
      self._get_underlying().update_model_paths(model, model_paths=model_paths)

  def set_model_identifier(self, model_identifier: str):
    super().set_model_identifier(model_identifier)
    if hasattr(self._get_underlying(), 'set_model_identifier'):
      self._get_underlying().set_model_identifier(model_identifier)

  def override_metrics(self, metrics_namespace: str = '') -> bool:
    return self._get_underlying().override_metrics(metrics_namespace)

  def should_garbage_collect_on_timeout(self) -> bool:
    if self._underlying is None:
      return super().share_model_across_processes()
    if (type(self._underlying).should_garbage_collect_on_timeout
        is not ModelHandler.should_garbage_collect_on_timeout):
      return self._underlying.should_garbage_collect_on_timeout()
    return self.share_model_across_processes()

  def should_spawn_model_process(self) -> bool:
    underlying = self._get_underlying()
    if (type(underlying).should_spawn_model_process
        is not ModelHandler.should_spawn_model_process):
      return underlying.should_spawn_model_process()
    return self.share_model_across_processes()

  def share_model_across_processes(self) -> bool:
    if super().share_model_across_processes():
      return True
    return self._get_underlying().share_model_across_processes()

  def model_copies(self) -> int:
    if self._model_copies is not None:
      return self._model_copies
    return self._get_underlying().model_copies()

  def validate_inference_args(self, inference_args: Optional[dict[str, Any]]):
    if self._underlying is not None:
      self._underlying.validate_inference_args(inference_args)
      self._validated_inference_args = True

  def load_model(self) -> Any:
    return self._get_underlying().load_model()

  def run_inference(
      self,
      batch: Sequence[Any],
      model: Any,
      inference_args: Optional[dict[str, Any]] = None) -> Iterable[Any]:
    underlying = self._get_underlying()
    if not self._validated_inference_args:
      underlying.validate_inference_args(inference_args)
      self._validated_inference_args = True
    return list(underlying.run_inference(batch, model, inference_args))

  def __getstate__(self):
    state = dict(self.__dict__)
    state['_underlying'] = None
    state['_validated_inference_args'] = False
    return state


def _make_input_field_preprocess_fn(
    input_field: Union[str, list[str]]) -> Callable[[Any], Any]:
  if isinstance(input_field, str):
    if not input_field:
      raise ValueError("input_field must be a non-empty string.")
    field_name = input_field

    def _extract_single(row):
      row_dict = row._asdict() if hasattr(row, '_asdict') else dict(row)
      if field_name not in row_dict:
        raise KeyError(f"input_field '{field_name}' not found in row: {row}")
      val = row_dict[field_name]
      if val is None:
        raise ValueError(f"input_field '{field_name}' is None in row: {row}")
      return val

    return _extract_single

  if not isinstance(input_field, Sequence) or not input_field:
    raise ValueError(
        "input_field must be a non-empty string or a non-empty list of "
        "non-empty strings.")
  field_names = list(input_field)
  if any(not isinstance(f, str) or not f for f in field_names):
    raise ValueError(
        "input_field must be a non-empty string or a non-empty list of "
        "non-empty strings.")

  def _extract_multi(row):
    row_dict = row._asdict() if hasattr(row, '_asdict') else dict(row)
    vals = []
    for f in field_names:
      if f not in row_dict:
        raise KeyError(f"input_field '{f}' not found in row: {row}")
      if row_dict[f] is None:
        raise ValueError(f"input_field '{f}' is None in row: {row}")
      vals.append(row_dict[f])
    return {f: v for f, v in zip(field_names, vals)}

  return _extract_multi


class ModelHandlerProvider:
  handler_types: dict[str, Callable[..., "ModelHandlerProvider"]] = {}
  _unwraps_prediction_result: bool = True

  def __init__(
      self,
      handler,
      preprocess: Optional[Union[dict[str, str], Callable[[Any], Any]]] = None,
      postprocess: Optional[Union[dict[str, str], Callable[[Any], Any]]] = None,
      input_field: Optional[Union[str, list[str]]] = None):
    self._handler = handler
    if callable(preprocess):
      self._preprocess_fn = preprocess
    elif preprocess:
      self._preprocess_fn = self.parse_processing_transform(
          preprocess, 'preprocess')
    elif input_field is not None:
      self._preprocess_fn = _make_input_field_preprocess_fn(input_field)
    else:
      self._preprocess_fn = self.default_preprocess_fn()

    if callable(postprocess):
      self._postprocess_fn = postprocess
    elif postprocess:
      self._postprocess_fn = self.parse_processing_transform(
          postprocess, 'postprocess')
    else:
      self._postprocess_fn = self.default_postprocess_fn()
    self._has_custom_postprocess = bool(postprocess)

  def inference_output_type(self):
    return Any

  @staticmethod
  def parse_processing_transform(processing_transform, typ):
    def _parse_config(callable=None, path=None, name=None):
      if callable and (path or name):
        raise ValueError(
            f"Cannot specify 'callable' with 'path' and 'name' for {typ} "
            f"function.")
      if path and name:
        with FileSystems.open(path) as f:
          script = f.read().decode()
        return python_callable.PythonCallableWithSource.load_from_script(
            script, name)
      elif callable:
        return python_callable.PythonCallableWithSource(callable)
      else:
        raise ValueError(
            f"Must specify one of 'callable' or 'path' and 'name' for {typ} "
            f"function.")

    if processing_transform:
      if isinstance(processing_transform, dict):
        return _parse_config(**processing_transform)
      else:
        raise ValueError("Invalid model_handler specification.")

  def underlying_handler(self):
    return self._handler

  @staticmethod
  def default_preprocess_fn():
    raise ValueError(
        'Model Handler does not implement a default preprocess '
        'method. Please define a preprocessing method using the '
        '\'preprocess\' tag. This is required in most cases because '
        'most models will have a different input shape, so the model '
        'cannot generalize how the input Row should be transformed. For '
        'an example preprocess method, see VertexAIModelHandlerJSONProvider')

  def _preprocess_fn_internal(self):
    return lambda row: (row, self._preprocess_fn(row))

  @staticmethod
  def default_postprocess_fn():
    return lambda x: x

  def _postprocess_fn_internal(self):
    return lambda result: (result[0], self._postprocess_fn(result[1]))

  @staticmethod
  def validate(model_handler_spec):
    raise NotImplementedError(type(ModelHandlerProvider))

  @classmethod
  def register_handler_type(cls, type_name):
    def apply(constructor):
      cls.handler_types[type_name] = constructor
      return constructor

    return apply

  @classmethod
  def create_handler(cls, model_handler_spec) -> "ModelHandlerProvider":
    typ = model_handler_spec['type']
    config = model_handler_spec['config']
    try:
      result = cls.handler_types[typ](**config)
      if not hasattr(result, 'to_json'):
        result.to_json = lambda: model_handler_spec
      return result
    except Exception as exn:
      raise ValueError(
          f'Unable to instantiate model handler of type {typ}. {exn}')


@ModelHandlerProvider.register_handler_type('VertexAI')
@ModelHandlerProvider.register_handler_type('VertexAIModelHandlerJSON')
class VertexAIModelHandlerJSONProvider(ModelHandlerProvider):
  def __init__(
      self,
      endpoint_id: str,
      project: str,
      location: str,
      preprocess: Optional[dict[str, str]] = None,
      postprocess: Optional[dict[str, str]] = None,
      experiment: Optional[str] = None,
      network: Optional[str] = None,
      private: bool = False,
      invoke_route: Optional[str] = None,
      min_batch_size: Optional[int] = None,
      max_batch_size: Optional[int] = None,
      max_batch_duration_secs: Optional[int] = None,
      large_model: bool = False,
      input_field: Optional[Union[str, list[str]]] = None,
      **kwargs):
    """
    ModelHandler for Vertex AI.

    This Model Handler can be used with RunInference to load a model hosted
    on VertexAI. Every model that is hosted on VertexAI should have three
    distinct, required, parameters - `endpoint_id`, `project` and `location`.
    These parameters tell the Model Handler how to access the model's endpoint
    so that input data can be sent using an API request, and inferences can be
    received as a response.

    This Model Handler also requires either a `preprocess` function or
    `input_field` to be defined. Preprocessing and Postprocessing are
    described in more detail in the
    RunInference docs:
    https://beam.apache.org/releases/yamldoc/current/#runinference

    Every model will have a unique input, but all requests should be
    JSON-formatted. For example, most language models such as Llama and Gemma
    expect a JSON with the key "prompt" (among other optional keys). In Python,
    JSON can be expressed as a dictionary.

    For example: ::

        - type: RunInference
          config:
            inference_tag: 'my_inference'
            model_handler:
              type: VertexAIModelHandlerJSON
              config:
                endpoint_id: 9876543210
                project: my-project
                location: us-east1
                preprocess:
                  callable: 'lambda x: {"prompt": x.prompt, "max_tokens": 50}'

    In the above example, which mimics a call to a Llama 3 model hosted on
    VertexAI, the preprocess function (in this case a lambda) takes in a Beam
    Row with a single field, "prompt", and maps it to a dict with the same
    field. It also specifies an optional parameter, "max_tokens", that tells the
    model the allowed token size (in this case input + output token size).

    Args:
      endpoint_id: the numerical ID of the Vertex AI endpoint to query.
      project: the GCP project name where the endpoint is deployed.
      location: the GCP location where the endpoint is deployed.
      preprocess: A python callable, defined either inline, or using a file,
        that is invoked on the input row before sending to the model to be
        loaded by this ModelHandler. This parameter is required by the
        `VertexAIModelHandlerJSON` ModelHandler.
      postprocess: A python callable, defined either inline, or using a file,
        that is invoked on the PredictionResult output by the ModelHandler
        before parsing into the output Beam Row under the field name defined
        by the inference_tag.
      experiment: Experiment label to apply to the
        queries. See
        https://cloud.google.com/vertex-ai/docs/experiments/intro-vertex-ai-experiments
        for more information.
      network: The full name of the Compute Engine
        network the endpoint is deployed on; used for private
        endpoints. The network or subnetwork Dataflow pipeline
        option must be set and match this network for pipeline
        execution.
        Ex: "projects/12345/global/networks/myVPC"
      private: If the deployed Vertex AI endpoint is
        private, set to true. Requires a network to be provided
        as well.
      invoke_route: The custom route path to use when invoking
        endpoints with arbitrary prediction routes. When specified, uses
        `Endpoint.invoke()` instead of `Endpoint.predict()`. The route
        should start with a forward slash, e.g., "/predict/v1".
        See
        https://cloud.google.com/vertex-ai/docs/predictions/use-arbitrary-custom-routes
        for more information.
      min_batch_size: The minimum batch size to use when batching
        inputs.
      max_batch_size: The maximum batch size to use when batching
        inputs.
      max_batch_duration_secs: The maximum amount of time to buffer
        a batch before emitting; used in streaming contexts.
    """

    if private and network is None:
      raise ValueError(
          "A VPC network must be provided to use a private endpoint.")
    if large_model:
      raise ValueError(
          "'large_model' is not supported for remote provider VertexAI.")

    clean_kwargs = {k: v for k, v in kwargs.items() if not k.startswith('_')}
    allowed_extra_kwargs = {
        'max_batch_weight',
        'element_size_fn',
        'batch_length_fn',
        'batch_bucket_boundaries',
        'num_retries',
        'throttle_delay_secs',
        'window_ms',
        'bucket_ms',
        'overload_ratio',
        'rate_limiter',
    }
    unsupported_keys = set(clean_kwargs) - allowed_extra_kwargs
    if unsupported_keys:
      raise ValueError(
          f"Unsupported parameters for VertexAI remote model handler: "
          f"{sorted(unsupported_keys)}.")

    def _build_vertex_handler():
      try:
        from apache_beam.ml.inference.vertex_ai_inference import VertexAIModelHandlerJSON
      except ImportError:
        raise ValueError(
            'Unable to import VertexAIModelHandlerJSON. Please '
            'install gcp dependencies: `pip install apache_beam[gcp]`')

      return VertexAIModelHandlerJSON(
          endpoint_id=str(endpoint_id),
          project=project,
          location=location,
          experiment=experiment,
          network=network,
          private=private,
          invoke_route=invoke_route,
          min_batch_size=min_batch_size,
          max_batch_size=max_batch_size,
          max_batch_duration_secs=max_batch_duration_secs,
          **clean_kwargs)

    _handler = _LazyYamlModelHandler(
        _build_vertex_handler,
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
        max_batch_duration_secs=max_batch_duration_secs,
        large_model=large_model,
        **_extract_model_handler_kwargs(clean_kwargs))

    super().__init__(_handler, preprocess, postprocess, input_field=input_field)

  @staticmethod
  def validate(model_handler_spec):
    if not model_handler_spec:
      raise ValueError("VertexAI model handler requires configuration.")
    missing = [
        k for k in ('endpoint_id', 'project', 'location')
        if not model_handler_spec.get(k)
    ]
    if missing:
      raise ValueError(
          f"VertexAI model handler missing required parameters: {missing}")

  def inference_output_type(self):
    return RowTypeConstraint.from_fields([('example', Any), ('inference', Any),
                                          ('model_id', Optional[str])])


@ModelHandlerProvider.register_handler_type('HuggingFacePipeline')
@ModelHandlerProvider.register_handler_type('HuggingFacePipelineModelHandler')
class HuggingFacePipelineModelHandlerProvider(ModelHandlerProvider):
  def __init__(
      self,
      task: Optional[str] = None,
      model: Optional[str] = None,
      preprocess: Optional[dict[str, str]] = None,
      postprocess: Optional[dict[str, str]] = None,
      device: Optional[Any] = None,
      inference_fn: Optional[dict[str, str]] = None,
      load_pipeline_args: Optional[dict[str, Any]] = None,
      min_batch_size: Optional[int] = None,
      max_batch_size: Optional[int] = None,
      max_batch_duration_secs: Optional[int] = None,
      large_model: bool = False,
      input_field: Optional[Union[str, list[str]]] = None,
      **kwargs):
    """
    ModelHandler for Hugging Face Pipelines.

    This Model Handler can be used with RunInference to load a model using
    Hugging Face pipelines. Hugging Face pipelines provide a simple way to
    perform inference on various tasks (e.g. text classification, token
    classification, text generation).

    This Model Handler requires either a `task` or `model` to be specified.
    Preprocessing and Postprocessing are described in more detail in the
    RunInference docs:
    https://beam.apache.org/releases/yamldoc/current/#runinference

    For example: ::

        - type: RunInference
          config:
            model_handler:
              type: HuggingFacePipelineModelHandler
              config:
                task: text-classification
                model: distilbert-base-uncased-finetuned-sst-2-english
                preprocess:
                  callable: 'lambda x: x.text'

    Args:
      task: The task for the pipeline. See Hugging Face documentation for
        a list of supported tasks.
      model: The model name on Hugging Face hub or a path to a local directory.
        If the model already defines the task, no need to specify the task.
      preprocess: A python callable, defined either inline, or using a file,
        that is invoked on the input row before sending to the model to be
        loaded by this ModelHandler.
      postprocess: A python callable, defined either inline, or using a file,
        that is invoked on the PredictionResult output by the ModelHandler
        before parsing into the output Beam Row.
      device: The device to run the pipeline on ('CPU' or 'GPU'). Defaults to
        GPU if available, otherwise CPU.
      inference_fn: The custom inference function to use.
      load_pipeline_args: Extra arguments to pass to the Hugging Face pipeline
        loader (e.g. `transformers.pipeline`).
      min_batch_size: The minimum batch size to use when batching inputs.
      max_batch_size: The maximum batch size to use when batching inputs.
      max_batch_duration_secs: The maximum amount of time to buffer a batch
        before emitting; used in streaming contexts.
      large_model: If true, share the loaded model across processes on a worker.
      input_field: Input field name (or list of field names) to extract when
        `preprocess` is not specified.
      **kwargs: Extra arguments to pass to the model handler.
    """
    if not task and not model:
      raise ValueError(
          "HuggingFacePipelineModelHandler requires either 'task' or "
          "'model' to be specified.")
    self._task = task
    self._model = model
    kwargs = {k: v for k, v in kwargs.items() if not k.startswith('_')}

    inference_fn_obj = self.parse_processing_transform(
        inference_fn, 'inference_fn') if inference_fn else None

    def _build_hf_handler():
      try:
        from apache_beam.ml.inference.huggingface_inference import HuggingFacePipelineModelHandler
      except ImportError:
        raise ValueError(
            'Unable to import HuggingFacePipelineModelHandler. Please '
            'install transformers dependencies.')

      handler_kwargs: dict[str, Any] = {}
      if inference_fn_obj:
        handler_kwargs['inference_fn'] = inference_fn_obj

      return HuggingFacePipelineModelHandler(
          task=task,
          model=model,
          device=device,
          load_pipeline_args=load_pipeline_args,
          min_batch_size=min_batch_size,
          max_batch_size=max_batch_size,
          max_batch_duration_secs=max_batch_duration_secs,
          large_model=large_model,
          **handler_kwargs,
          **kwargs)

    _handler = _LazyYamlModelHandler(
        _build_hf_handler,
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
        max_batch_duration_secs=max_batch_duration_secs,
        large_model=large_model,
        **_extract_model_handler_kwargs(kwargs))

    super().__init__(_handler, preprocess, postprocess, input_field=input_field)

  @staticmethod
  def validate(config):
    if not config or (not config.get('task') and not config.get('model')):
      raise ValueError(
          "HuggingFacePipelineModelHandler requires either 'task' or "
          "'model' to be specified.")

  def inference_output_type(self):
    return Any


@ModelHandlerProvider.register_handler_type('Custom')
@ModelHandlerProvider.register_handler_type('CustomModelHandler')
class CustomModelHandlerProvider(ModelHandlerProvider):
  """ModelHandler provider for custom Python callables, factories, or scripts.

  Note that because custom handlers are instantiated lazily on workers via
  ``_LazyYamlModelHandler``, expansion-time overrides on a factory-returned
  ``ModelHandler`` (such as ``batch_elements_kwargs``, ``get_resource_hints``,
  or ``should_skip_batching``) are not consulted during ``RunInference.expand``.
  Configure batching options directly in ``model_config`` or ``model_kwargs``.
  """
  def __init__(
      self,
      callable: Optional[Union[str, Callable[..., Any]]] = None,  # pylint: disable=redefined-builtin
      path: Optional[str] = None,
      name: Optional[str] = None,
      inference_fn: Optional[Union[dict[str, str], str, Callable[...,
                                                                 Any]]] = None,
      load_model_fn: Optional[Union[dict[str, str], str, Callable[[],
                                                                  Any]]] = None,
      model_kwargs: Optional[dict[str, Any]] = None,
      preprocess: Optional[dict[str, str]] = None,
      postprocess: Optional[dict[str, str]] = None,
      min_batch_size: Optional[int] = None,
      max_batch_size: Optional[int] = None,
      max_batch_duration_secs: Optional[int] = None,
      large_model: bool = False,
      input_field: Optional[Union[str, list[str]]] = None,
      **kwargs):
    has_factory = bool(callable or path or name)
    has_fn = bool(inference_fn or load_model_fn)
    if has_factory and has_fn:
      raise ValueError(
          "Cannot specify 'callable'/'path'/'name' together with "
          "'inference_fn' or 'load_model_fn' in Custom model handler.")
    if bool(path) != bool(name):
      raise ValueError(
          "Custom model handler requires both 'path' and 'name' together.")
    if callable and (path or name):
      raise ValueError(
          "Cannot specify 'callable' together with 'path' and 'name' in "
          "Custom model handler.")
    if model_kwargs is not None and not isinstance(model_kwargs, Mapping):
      raise ValueError(
          f"'model_kwargs' must be a mapping, got "
          f"{type(model_kwargs).__name__}.")
    if model_kwargs and has_fn:
      raise ValueError(
          "Cannot specify 'model_kwargs' with 'inference_fn' in Custom model "
          "handler.")
    if not (callable or (path and name) or inference_fn):
      raise ValueError(
          "Custom model handler requires either 'callable', 'path' and 'name', "
          "or 'inference_fn'.")
    clean_kwargs = {k: v for k, v in kwargs.items() if not k.startswith('_')}
    if has_fn:
      unknown_keys = set(clean_kwargs) - _MODEL_HANDLER_BASE_KWARGS
      if unknown_keys:
        raise ValueError(
            f"Unexpected parameters for Custom inference_fn model handler: "
            f"{sorted(unknown_keys)}.")
    builtins_callable = __builtins__['callable'] if isinstance(
        __builtins__, dict) else __builtins__.callable

    def _prepare_spec(spec, label):
      if spec is None or builtins_callable(spec):
        return ('callable', spec)
      if isinstance(spec, str):
        return ('source', spec)
      if isinstance(spec, dict):
        allowed_keys = {'callable', 'path', 'name'}
        extra_keys = {k for k in spec if not k.startswith('_')} - allowed_keys
        if extra_keys:
          raise ValueError(
              f"Unexpected keys for {label} specification: "
              f"{sorted(extra_keys)}. Allowed keys are: "
              f"{sorted(allowed_keys)}.")
        cfg_callable = spec.get('callable')
        cfg_path = spec.get('path')
        cfg_name = spec.get('name')
        if cfg_callable is not None and (cfg_path or cfg_name):
          raise ValueError(
              f"Cannot specify 'callable' with 'path' and 'name' for {label} "
              f"function.")
        if cfg_path and cfg_name:
          with FileSystems.open(cfg_path) as f:
            script = f.read().decode()
          return ('script', (script, cfg_name))
        if cfg_callable is not None:
          if builtins_callable(cfg_callable):
            return ('callable', cfg_callable)
          if isinstance(cfg_callable, str) and cfg_callable:
            return ('source', cfg_callable)
          raise ValueError(
              f"Invalid 'callable' for {label} function: expected non-empty "
              f"str or callable, got {type(cfg_callable).__name__}.")
        raise ValueError(
            f"Must specify one of 'callable' or 'path' and 'name' for {label} "
            f"function.")
      raise ValueError(f"Invalid {label} specification: {spec}")

    def _materialize_fn(prepared):
      kind, val = prepared
      if val is None or kind == 'callable':
        return val
      if kind == 'source':
        return python_callable.PythonCallableWithSource(val)
      script, fn_name = val
      return python_callable.PythonCallableWithSource.load_from_script(
          script, fn_name)

    if has_factory:
      if builtins_callable(callable) or isinstance(callable, ModelHandler):
        prepared_factory = ('callable', callable)
      elif path and name:
        with FileSystems.open(path) as f:
          script = f.read().decode()
        prepared_factory = ('script', (script, name))
      elif isinstance(callable, str):
        prepared_factory = ('source', callable)
      else:
        raise ValueError(
            f"Invalid 'callable' specification for Custom model handler: "
            f"expected str, callable, or ModelHandler, got "
            f"{type(callable).__name__}.")
      prepared_inference_fn = ('callable', None)
      prepared_load_fn = ('callable', None)
    else:
      prepared_factory = ('callable', None)
      prepared_inference_fn = _prepare_spec(inference_fn, 'inference_fn')
      prepared_load_fn = _prepare_spec(load_model_fn, 'load_model_fn')

    base_mh_kwargs: dict[str, Any] = {}
    if model_kwargs:
      base_mh_kwargs.update(_extract_model_handler_kwargs(model_kwargs))
    base_mh_kwargs.update(_extract_model_handler_kwargs(clean_kwargs))
    for explicit_key, explicit_val in (
        ('min_batch_size', min_batch_size),
        ('max_batch_size', max_batch_size),
        ('max_batch_duration_secs', max_batch_duration_secs),
    ):
      if explicit_val is not None:
        base_mh_kwargs[explicit_key] = explicit_val
    if large_model:
      base_mh_kwargs['large_model'] = True

    def _build_custom_handler():
      factory_fn = _materialize_fn(prepared_factory)
      if factory_fn is not None:
        resolved = getattr(factory_fn, '_callable', factory_fn)
        if isinstance(resolved, ModelHandler):
          return resolved
        init_kwargs = dict(model_kwargs or {})
        try:
          sig_params = inspect.signature(resolved).parameters
          accepts_var_kw = any(
              p.kind == inspect.Parameter.VAR_KEYWORD
              for p in sig_params.values())
        except (TypeError, ValueError):
          sig_params = None
          accepts_var_kw = False
        for k, v in clean_kwargs.items():
          if k in _MODEL_HANDLER_BASE_KWARGS:
            if sig_params is not None and (k in sig_params or accepts_var_kw):
              init_kwargs[k] = v
          else:
            init_kwargs[k] = v
        if large_model and 'large_model' not in init_kwargs:
          if sig_params is not None and ('large_model' in sig_params or
                                         accepts_var_kw):
            init_kwargs['large_model'] = True
        return resolved(**init_kwargs)
      return _FunctionModelHandler(
          inference_fn=_materialize_fn(prepared_inference_fn),
          load_model_fn=_materialize_fn(prepared_load_fn),
          **base_mh_kwargs)

    _handler = _LazyYamlModelHandler(_build_custom_handler, **base_mh_kwargs)
    super().__init__(_handler, preprocess, postprocess, input_field=input_field)

  @staticmethod
  def validate(config):
    if not config:
      raise ValueError(
          "Custom model handler requires either 'callable', 'path' and 'name', "
          "or 'inference_fn'.")
    has_factory = bool(
        config.get('callable') or config.get('path') or config.get('name'))
    has_fn = bool(config.get('inference_fn') or config.get('load_model_fn'))
    if has_factory and has_fn:
      raise ValueError(
          "Cannot specify 'callable'/'path'/'name' together with "
          "'inference_fn' or 'load_model_fn' in Custom model handler.")
    if bool(config.get('path')) != bool(config.get('name')):
      raise ValueError(
          "Custom model handler requires both 'path' and 'name' together.")
    if config.get('callable') and (config.get('path') or config.get('name')):
      raise ValueError(
          "Cannot specify 'callable' together with 'path' and 'name' in "
          "Custom model handler.")
    if config.get('model_kwargs') and has_fn:
      raise ValueError(
          "Cannot specify 'model_kwargs' with 'inference_fn' in Custom model "
          "handler.")
    if not (config.get('callable') or
            (config.get('path') and config.get('name')) or
            config.get('inference_fn')):
      raise ValueError(
          "Custom model handler requires either 'callable', 'path' and 'name', "
          "or 'inference_fn'.")


class _PostprocessAndAttachDoFn(beam.DoFn):
  def __init__(
      self,
      postprocess_fn: Callable[[Any], Any],
      output_field: str,
      flatten_predictions: bool = False,
      unwrap_prediction_result: bool = False,
      convert_mappings: bool = False):
    self._postprocess_fn = postprocess_fn
    self._output_field = output_field
    self._flatten_predictions = flatten_predictions
    self._unwrap_prediction_result = unwrap_prediction_result
    self._convert_mappings = convert_mappings

  @staticmethod
  def _unwrap(pred: Any, unwrap_single_list: bool = False) -> Any:
    val = pred.inference if isinstance(pred, PredictionResult) else pred
    if (unwrap_single_list and isinstance(val,
                                          (list, tuple)) and len(val) == 1 and
        (isinstance(val[0], Mapping) or hasattr(val[0], '_asdict'))):
      val = val[0]
    return val

  def process(self, element: tuple[Any, Any], *args, **kwargs):
    row, raw_pred = element
    processed = self._postprocess_fn(raw_pred)
    row_dict = dict(row._asdict()) if hasattr(row, '_asdict') else dict(row)

    if self._flatten_predictions:
      val = self._unwrap(processed, unwrap_single_list=True)
      if hasattr(val, '_asdict'):
        val = val._asdict()
      if isinstance(val, Mapping):
        for k, v in val.items():
          row_dict[f"{self._output_field}_{k}"] = _convert_value(
              v, convert_mappings=True)
      else:
        row_dict[self._output_field] = _convert_value(
            val, convert_mappings=True)
    else:
      if self._unwrap_prediction_result:
        val = self._unwrap(processed, unwrap_single_list=self._convert_mappings)
        val = _convert_value(val, convert_mappings=True)
      elif self._convert_mappings:
        val = _convert_value(processed, convert_mappings=True)
      else:
        val = processed
      row_dict[self._output_field] = val

    yield beam.Row(**row_dict)


class _YamlRunInferenceTransform(beam.PTransform):
  def __init__(
      self,
      model_handler_provider: ModelHandlerProvider,
      output_field: str,
      inference_args: Optional[dict[str, Any]] = None,
      flatten_predictions: bool = False,
      output_type: Optional[Any] = None,
      declarative_mode: bool = False):
    self._provider = model_handler_provider
    self._output_field = output_field
    self._inference_args = inference_args
    self._flatten_predictions = flatten_predictions
    self._output_type = (
        SafeLineLoader.strip_metadata(output_type)
        if output_type is not None else None)
    self._declarative_mode = declarative_mode

  def _output_fields_for_inference(self) -> Optional[list[tuple[str, Any]]]:
    if self._flatten_predictions:
      if isinstance(self._output_type, Mapping):
        if not self._output_type:
          raise ValueError(
              "output_type mapping must not be empty when "
              "flatten_predictions is True.")
        return [(f"{self._output_field}_{k}", _parse_type_spec(v))
                for k, v in self._output_type.items()]
      if self._output_type is not None:
        _parse_type_spec(self._output_type)
      # Without an explicit Mapping output_type, flattened field names and
      # types are unknown at pipeline construction time.
      return None
    if self._output_type is not None:
      return [(self._output_field, _parse_type_spec(self._output_type))]
    unwrap_pred = (
        self._declarative_mode and
        not self._provider._has_custom_postprocess and
        getattr(self._provider, '_unwraps_prediction_result', True))
    inferred_type = (
        Any if unwrap_pred else self._provider.inference_output_type())
    return [(self._output_field, inferred_type)]

  def infer_output_type(self, input_type):
    new_fields = self._output_fields_for_inference()
    if new_fields is None:
      return typehints.Any
    try:
      if isinstance(input_type, RowTypeConstraint):
        base_fields = list(input_type._fields)
      else:
        base_fields = list(named_fields_from_element_type(input_type))
    except Exception:
      return typehints.Any
    if not base_fields:
      return typehints.Any
    merged = dict(base_fields)
    for name, typ in new_fields:
      merged[name] = typ
    return RowTypeConstraint.from_fields(list(merged.items()))

  def expand(self, pcoll):
    inferred_schema = self.infer_output_type(pcoll.element_type)
    underlying = self._provider.underlying_handler()
    unwrap_pred = ((self._declarative_mode or self._output_type is not None) and
                   not self._provider._has_custom_postprocess and
                   getattr(self._provider, '_unwraps_prediction_result', True))
    convert_mappings = isinstance(self._output_type, Mapping)

    pre_pcoll = pcoll | "Preprocess" >> beam.Map(
        self._provider._preprocess_fn_internal())
    inferred_pcoll = pre_pcoll | RunInference(
        model_handler=KeyedModelHandler(underlying),
        inference_args=self._inference_args)
    main_out = inferred_pcoll | "PostprocessAndAttach" >> beam.ParDo(
        _PostprocessAndAttachDoFn(
            postprocess_fn=self._provider._postprocess_fn,
            output_field=self._output_field,
            flatten_predictions=self._flatten_predictions,
            unwrap_prediction_result=unwrap_pred,
            convert_mappings=convert_mappings))
    if inferred_schema != typehints.Any:
      main_out.element_type = inferred_schema
    return main_out


# The API key sent to OpenAI-compatible servers that do not require
# authentication, as the OpenAI client requires an API key to be set. This is
# the placeholder that vLLM's documentation uses.
_OPENAI_PLACEHOLDER_API_KEY = 'EMPTY'


def _openai_chat_completion_text(result) -> Optional[str]:
  """Returns the text of the first choice of a chat completion result.

  Only the first choice is returned, even if more than one is requested (e.g.
  using `n` in inference_args). The text is None if the response has no text
  content, e.g. for refusals or tool calls.
  """
  return result.inference.choices[0].message.content


def _openai_embedding_vector(result) -> list[float]:
  """Returns the embedding of an embedding result as a list of floats."""
  embedding = result.inference.embedding
  if isinstance(embedding, str):
    # E.g. with encoding_format: base64 in inference_args.
    raise ValueError(
        'OpenAIModelHandler received an embedding encoded as a string, but '
        'only embeddings encoded as lists of floats are supported. Remove '
        'encoding_format from inference_args, or set it to float, or use a '
        'postprocess function to decode the embedding.')
  return list(embedding)


@ModelHandlerProvider.register_handler_type('OpenAI')
@ModelHandlerProvider.register_handler_type('OpenAIModelHandler')
class OpenAIModelHandlerProvider(ModelHandlerProvider):
  _unwraps_prediction_result: bool = False
  # For each supported request type: the name of the openai_inference request
  # function to use, and the default postprocess function and its output type.
  _REQUEST_TYPES = {
      'chat_completion': (
          'chat_completion_from_string',
          _openai_chat_completion_text,
          Optional[str]),
      'embedding': (
          'embedding_from_string', _openai_embedding_vector, list[float]),
  }

  def __init__(
      self,
      model_name: str,
      request_type: str,
      preprocess: Optional[dict[str, str]] = None,
      postprocess: Optional[dict[str, str]] = None,
      api_key_secret: Optional[str] = None,
      base_url: Optional[str] = None,
      min_batch_size: Optional[int] = None,
      max_batch_size: Optional[int] = None,
      max_batch_duration_secs: Optional[int] = None,
      large_model: bool = False,
      input_field: Optional[Union[str, list[str]]] = None):
    """
    ModelHandler for OpenAI models.

    This Model Handler can be used with RunInference to send requests to
    OpenAI models through the OpenAI API, or to models served by an
    OpenAI-compatible API (such as vLLM, Ollama or the Azure OpenAI v1 API)
    through `base_url`.

    The `preprocess` function (or `input_field`) maps each input row to the
    text to send. The inference is the text of the response for
    `chat_completion` requests, or the embedding, as a list of floats, for
    `embedding` requests, so that later transforms and sinks can use it
    directly.

    For example: ::

        - type: RunInference
          config:
            inference_args:
              system: 'Answer in one sentence.'
            model_handler:
              type: OpenAIModelHandler
              config:
                request_type: chat_completion
                model_name: gpt-4o-mini
                api_key_secret: projects/my-project/secrets/openai-key
                preprocess:
                  callable: 'lambda row: row.question'

    The API key is read from Google Cloud Secret Manager by the workers when
    the pipeline is executed, so it is not included in the pipeline. The
    service account of the workers needs access to the secret, e.g. through
    the Secret Manager Secret Accessor role
    (roles/secretmanager.secretAccessor).

    The `inference_args` of RunInference are passed to the OpenAI API, e.g.
    `temperature` for chat completions, or `dimensions` for embeddings. For
    chat completions, `system` adds a system message to each request. Without
    a `postprocess` function, only the first choice of each chat completion
    is used (even if more are requested using `n`), and only embeddings
    encoded as floats (the default `encoding_format`) are supported.

    The `openai` package needs to be installed on the workers (for example,
    using the `requirements_file` pipeline option), but it is not needed for
    constructing and submitting the pipeline.

    Args:
      model_name: The model to send requests to, e.g. `gpt-4o-mini` for chat
        completions, or `text-embedding-3-small` for embeddings.
      request_type: The type of request to send for each input: either
        `chat_completion`, to send the text as a user message to the Chat
        Completions API, or `embedding`, to embed the text using the
        Embeddings API.
      preprocess: A python callable, defined either inline, or using a file,
        that is invoked on the input row to return the text (a string) to
        send to the model.
      postprocess: A python callable, defined either inline, or using a file,
        that is invoked on the PredictionResult output by the ModelHandler
        before parsing into the output Beam Row under the field name defined
        by the inference_tag. The `inference` of the PredictionResult is the
        OpenAI response object: a ChatCompletion for `chat_completion`
        requests, or an Embedding for `embedding` requests. If not set, the
        inference is the text content of the first choice for
        `chat_completion` requests, which is null if the response has no
        text content (e.g. for refusals or tool calls), or the embedding (a
        list of floats) for `embedding` requests.
      api_key_secret: The Google Cloud Secret Manager secret version that
        contains the OpenAI API key, e.g.
        `projects/<project>/secrets/<secret>/versions/<version>`. For a
        secret without a version, e.g. `projects/<project>/secrets/<secret>`,
        the latest version is used. If neither `api_key_secret` nor
        `base_url` is set, the `OPENAI_API_KEY` environment variable of the
        workers is used.
      base_url: The base URL of an OpenAI-compatible API, e.g.
        `http://my-vllm-server:8000/v1`, or
        `https://<resource>.openai.azure.com/openai/v1/` for the Azure OpenAI
        v1 API. Defaults to the OpenAI API. If `base_url` is set without
        `api_key_secret`, the placeholder API key `EMPTY` is sent, for servers
        that do not require authentication.
      min_batch_size: The minimum batch size to use when batching inputs.
      max_batch_size: The maximum batch size to use when batching inputs.
        Defaults to 32 for `chat_completion` requests, which are sent
        concurrently, and to 2048 for `embedding` requests, the most inputs
        that the Embeddings API accepts in one request.
      max_batch_duration_secs: The maximum amount of time to buffer a batch
        before emitting; used in streaming contexts.
    """
    # openai_inference does not import openai, which is only needed by the
    # workers.
    from apache_beam.ml.inference import openai_inference

    if large_model:
      raise ValueError(
          "'large_model' is not supported for remote provider "
          "OpenAIModelHandler.")

    if request_type not in self._REQUEST_TYPES:
      raise ValueError(
          f'Invalid request_type {request_type!r} for OpenAIModelHandler. '
          f'Supported request types are: {", ".join(self._REQUEST_TYPES)}.')
    request_fn_name, default_postprocess_fn, output_type = (
        self._REQUEST_TYPES[request_type])
    # Used by default_postprocess_fn(), which is called by
    # ModelHandlerProvider.__init__(), and by inference_output_type().
    self._default_postprocess_fn = default_postprocess_fn
    # Matches ModelHandlerProvider.__init__(), which uses the default
    # postprocess function if postprocess is not set or empty.
    self._output_type = output_type if not postprocess else Any

    # The OpenAI client requires an API key, which OpenAI-compatible servers
    # might not, so a placeholder is used for those.
    api_key = (
        _OPENAI_PLACEHOLDER_API_KEY
        if base_url is not None and api_key_secret is None else None)

    _handler = openai_inference.OpenAIModelHandler(
        model_name=model_name,
        request_fn=getattr(openai_inference, request_fn_name),
        api_key=api_key,
        api_key_secret=api_key_secret,
        base_url=base_url,
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
        max_batch_duration_secs=max_batch_duration_secs)

    super().__init__(_handler, preprocess, postprocess, input_field=input_field)

  @staticmethod
  def validate(model_handler_spec):
    pass

  def default_postprocess_fn(self):
    # Returns plain values, rather than OpenAI response objects, that later
    # transforms and sinks can use.
    return self._default_postprocess_fn

  def inference_output_type(self):
    return self._output_type


@beam.ptransform.ptransform_fn
def run_inference(
    pcoll,
    model_handler: Optional[dict[str, Any]] = None,
    inference_tag: Optional[str] = 'inference',
    inference_args: Optional[dict[str, Any]] = None,
    *,
    provider: Optional[str] = None,
    model_config: Optional[dict[str, Any]] = None,
    input_field: Optional[Union[str, list[str]]] = None,
    output_field: Optional[str] = None,
    flatten_predictions: bool = False,
    output_type: Optional[Any] = None,
    min_batch_size: Optional[int] = None,
    max_batch_size: Optional[int] = None,
    max_batch_duration_secs: Optional[int] = None,
    large_model: Optional[bool] = None) -> beam.PCollection[beam.Row]:  # pylint: disable=line-too-long
  """
  A transform that takes the input rows, containing examples (or features), for
  use on an ML model. The transform then appends the inferences
  (or predictions) for those examples to the input row.

  Either `model_handler` or `provider` (with `model_config`) must be specified.
  The ModelHandler is responsible for configuring how the ML model will be
  loaded and how input data will be passed to it. Every ModelHandler has a
  config tag, similar to how a transform is defined, where the parameters are
  defined.

  For example: ::

      - type: RunInference
        config:
          model_handler:
            type: ModelHandler
            config:
              param_1: arg1
              param_2: arg2
              ...

  By default, the RunInference transform will return the
  input row with a single field appended named by the `inference_tag` parameter
  ("inference" by default) that contains the inference directly returned by the
  underlying ModelHandler, after any optional postprocessing.

  For example, if the input had the following: ::

      Row(question="What is a car?")

  The output row would look like: ::

      Row(question="What is a car?", inference=...)

  where the `inference` tag can be overridden with the `inference_tag`
  parameter.

  However, if one specified the following transform config: ::

      - type: RunInference
        config:
          inference_tag: my_inference
          model_handler: ...

  The output row would look like: ::

      Row(question="What is a car?", my_inference=...)

  See more complete documentation on the underlying
  [RunInference](https://beam.apache.org/documentation/ml/inference-overview/)
  transform.

  ### Preprocessing input data

  In most cases, the model will be expecting data in a particular data format,
  whether it be a Python Dict, PyTorch tensor, etc. However, the outputs of all
  built-in Beam YAML transforms are Beam Rows. To allow for transforming
  the Beam Row into a data format the model recognizes, each ModelHandler is
  equipped with a `preprocessing` parameter for performing necessary data
  preprocessing. It is possible for a ModelHandler to define a default
  preprocessing function, but in most cases, one will need to be specified by
  the caller.

  For example, using `callable`: ::

      pipeline:
        type: chain

        transforms:
          - type: Create
            config:
              elements:
                - question: "What is a car?"
                - question: "Where is the Eiffel Tower located?"

          - type: RunInference
            config:
              model_handler:
                type: ModelHandler
                config:
                  param_1: arg1
                  param_2: arg2
                  preprocess:
                    callable: 'lambda row: {"prompt": row.question}'
                  ...

  In the above example, the Create transform generates a collection of two Beam
  Row elements, each with a single field - "question". The model, however,
  expects a Python Dict with a single key, "prompt". In this case, we can
  specify a simple Lambda function (alternatively could define a full function),
  to map the data.

  ### Postprocessing predictions

  It is also possible to define a postprocessing function to postprocess the
  data output by the ModelHandler. See the documentation for the ModelHandler
  you intend to use (list defined below under `model_handler` parameter doc).

  In many cases, before postprocessing, the object
  will be a
  [PredictionResult](https://beam.apache.org/releases/pydoc/BEAM_VERSION/apache_beam.ml.inference.base.html#apache_beam.ml.inference.base.PredictionResult). # pylint: disable=line-too-long
  This type behaves very similarly to a Beam Row and fields can be accessed
  using dot notation. However, make sure to check the docs for your ModelHandler
  to see which fields its PredictionResult contains or if it returns a
  different object altogether.

  For example: ::

      - type: RunInference
        config:
          model_handler:
            type: ModelHandler
            config:
              param_1: arg1
              param_2: arg2
              postprocess:
                callable: |
                  def fn(x: PredictionResult):
                    return beam.Row(x.example, x.inference, x.model_id)
              ...

  The above example demonstrates converting the original output data type (in
  this case it is PredictionResult), and converts to a Beam Row, which allows
  for easier mapping in a later transform.

  ### File-based pre/postprocessing functions

  For both preprocessing and postprocessing, it is also possible to specify a
  Python UDF (User-defined function) file that contains the function. This is
  possible by specifying the `path` to the file (local file or GCS path) and
  the `name` of the function in the file.

  For example: ::

      - type: RunInference
        config:
          model_handler:
            type: ModelHandler
            config:
              param_1: arg1
              param_2: arg2
              preprocess:
                path: gs://my-bucket/path/to/preprocess.py
                name: my_preprocess_fn
              postprocess:
                path: gs://my-bucket/path/to/postprocess.py
                name: my_postprocess_fn
              ...

  Args:
    model_handler: Specifies the parameters for the respective
          model_handler in a YAML/JSON format. To see the full set of
          handler_config parameters, see their corresponding doc pages:

            - [VertexAIModelHandlerJSON](https://beam.apache.org/releases/pydoc/current/apache_beam.yaml.yaml_ml.VertexAIModelHandlerJSONProvider) # pylint: disable=line-too-long
            - [HuggingFacePipelineModelHandler](https://beam.apache.org/releases/pydoc/current/apache_beam.yaml.yaml_ml.HuggingFacePipelineModelHandlerProvider) # pylint: disable=line-too-long
            - [OpenAIModelHandler](https://beam.apache.org/releases/pydoc/current/apache_beam.yaml.yaml_ml.OpenAIModelHandlerProvider) # pylint: disable=line-too-long
            - [CustomModelHandler](https://beam.apache.org/releases/pydoc/current/apache_beam.yaml.yaml_ml.CustomModelHandlerProvider) # pylint: disable=line-too-long
    inference_tag: The tag to use for the returned inference. Default is
      'inference'.
    inference_args: Extra arguments for models whose inference call requires
      extra parameters. Make sure to check the underlying ModelHandler docs to
      see which args are allowed.
    provider: Declarative shorthand for the model handler type (e.g.
      `'HuggingFacePipeline'`, `'VertexAI'`, `'OpenAI'`, `'Custom'`). Mutually
      exclusive with `model_handler`.
    model_config: Configuration dictionary for `provider`.
    input_field: Input field name (or list of field names) to extract from each
      input Row when `preprocess` is not specified.
    output_field: Output field name for attaching the inference result (takes
      precedence over `inference_tag`).
    flatten_predictions: If true, flatten mapping/row prediction outputs into
      `<output_field>_<key>` columns on the output Row.
    output_type: Optional type specification (scalar type name or nested
      mapping of field names to type names) for output schema inference.
    min_batch_size: Minimum batch size for batching inputs before inference.
    max_batch_size: Maximum batch size for batching inputs before inference.
    max_batch_duration_secs: Maximum time in seconds to buffer a batch before
      emitting in streaming pipelines.
    large_model: If true, share the loaded model across worker processes.

  """

  options.YamlOptions.check_enabled(pcoll.pipeline, 'ML')

  declarative_mode = provider is not None
  if provider is not None and model_handler is not None:
    raise ValueError(
        "Cannot specify both 'provider' and 'model_handler' in RunInference.")
  if provider is None and model_config is not None:
    raise ValueError(
        "Cannot specify 'model_config' without 'provider' in RunInference.")
  if provider is not None:
    if model_config is not None and not isinstance(model_config, Mapping):
      raise ValueError(
          f"'model_config' must be a mapping, got "
          f"{type(model_config).__name__}.")
    model_handler = {'type': provider, 'config': model_config or {}}

  if not isinstance(model_handler, dict):
    raise ValueError(
        'Invalid model_handler specification. Expected dict but was '
        f'{type(model_handler)}.')
  expected_model_handler_params = {'type', 'config'}
  given_model_handler_params = set(
      SafeLineLoader.strip_metadata(model_handler).keys())
  extra_params = given_model_handler_params - expected_model_handler_params
  if extra_params:
    raise ValueError(f'Unexpected parameters in model_handler: {extra_params}')
  missing_params = expected_model_handler_params - given_model_handler_params
  if missing_params:
    raise ValueError(f'Missing parameters in model_handler: {missing_params}')
  typ = model_handler['type']
  model_handler_provider_type = ModelHandlerProvider.handler_types.get(
      typ, None)
  if not model_handler_provider_type:
    raise NotImplementedError(f'Unknown model handler type: {typ}.')

  raw_cfg = model_handler['config']
  if raw_cfg is not None and not isinstance(raw_cfg, Mapping):
    raise ValueError(
        f"model_handler['config'] must be a mapping, got "
        f"{type(raw_cfg).__name__}.")
  handler_cfg = (
      dict(SafeLineLoader.strip_metadata(raw_cfg)) if raw_cfg else {})
  clean_input_field = (
      SafeLineLoader.strip_metadata(input_field)
      if input_field is not None else None)
  if clean_input_field is not None and 'input_field' not in handler_cfg:
    handler_cfg['input_field'] = clean_input_field
  if min_batch_size is not None and 'min_batch_size' not in handler_cfg:
    handler_cfg['min_batch_size'] = min_batch_size
  if max_batch_size is not None and 'max_batch_size' not in handler_cfg:
    handler_cfg['max_batch_size'] = max_batch_size
  if (max_batch_duration_secs is not None and
      'max_batch_duration_secs' not in handler_cfg):
    handler_cfg['max_batch_duration_secs'] = max_batch_duration_secs
  if large_model is not None and 'large_model' not in handler_cfg:
    handler_cfg['large_model'] = large_model

  normalized_spec = {'type': typ, 'config': handler_cfg}
  model_handler_provider_type.validate(handler_cfg)
  model_handler_provider = ModelHandlerProvider.create_handler(normalized_spec)

  target_output_field = (
      output_field if output_field is not None else inference_tag)
  if target_output_field is None or not str(target_output_field):
    raise ValueError(
        "Must specify a non-empty 'output_field' or 'inference_tag' in "
        "RunInference.")
  target_output_field = str(target_output_field)

  return pcoll | _YamlRunInferenceTransform(
      model_handler_provider=model_handler_provider,
      output_field=target_output_field,
      inference_args=inference_args,
      flatten_predictions=flatten_predictions,
      output_type=output_type,
      declarative_mode=declarative_mode)


def _config_to_obj(spec):
  if 'type' not in spec:
    raise ValueError(f"Missing type in ML transform spec {spec}")
  if 'config' not in spec:
    raise ValueError(f"Missing config in ML transform spec {spec}")
  constructor = _transform_constructors.get(spec['type'])
  if constructor is None:
    raise ValueError("Unknown ML transform type: %r" % spec['type'])
  return constructor(**spec['config'])


@beam.ptransform.ptransform_fn
def ml_transform(
    pcoll,
    write_artifact_location: Optional[str] = None,
    read_artifact_location: Optional[str] = None,
    transforms: Optional[list[Any]] = None):
  if MLTransform is None:
    raise ValueError(
        'No MLTransform found. Please install tensorflow-transform or '
        'sentence-transformers to use this transform.')
  options.YamlOptions.check_enabled(pcoll.pipeline, 'ML')
  result_ml_transform = MLTransform(
      write_artifact_location=write_artifact_location,
      read_artifact_location=read_artifact_location,
      transforms=[_config_to_obj(t) for t in transforms] if transforms else [])

  if transforms:
    embedding_transforms = [
        t for t in transforms if t.get('type', '').endswith('Embeddings')
    ]
    if embedding_transforms:
      from apache_beam.typehints import List
      try:
        if pcoll.element_type:
          columns_to_change = {
              col
              for t_spec in embedding_transforms
              for col in t_spec.get('config', {}).get('columns', [])
          }
          new_fields = named_fields_from_element_type(pcoll.element_type)
          final_fields = [
              (name, List[float] if name in columns_to_change else typ)
              for name, typ in new_fields
          ]
          output_schema = RowTypeConstraint.from_fields(final_fields)
          return pcoll | result_ml_transform.with_output_types(output_schema)
      except TypeError:
        # If we can't get a schema, just return the result.
        pass
  return pcoll | result_ml_transform


if MLTransform is not None:
  ml_transform.__doc__ = MLTransform.__doc__
