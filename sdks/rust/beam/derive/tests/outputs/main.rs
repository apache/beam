/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

//! Integration tests for `#[derive(Outputs)]`.

use beam_derive::Outputs;
use stub::internals::{Emitter, OutputDeclarer};
use stub::transforms::Outputs as _;
use stub::values::POutput as _;

mod stub {
    pub(crate) mod coders {
        pub(crate) trait DefaultCoder {}
    }

    pub(crate) mod pipeline {
        #[derive(Debug)]
        pub(crate) struct Pipeline;
    }

    pub(crate) mod values {
        use std::collections::HashMap;
        use std::fmt;
        use std::marker::PhantomData;

        use super::pipeline::Pipeline;

        pub(crate) struct PCollection<T> {
            id: String,
            pipeline: Pipeline,
            _marker: PhantomData<T>,
        }

        impl<T> PCollection<T> {
            pub(crate) fn new(id: &str) -> Self {
                Self {
                    id: id.to_string(),
                    pipeline: Pipeline,
                    _marker: PhantomData,
                }
            }

            pub(crate) fn id(&self) -> &str {
                &self.id
            }
        }

        // Matches `beam_core::values::PCollection`: implements Debug without `T: Debug`.
        impl<T> fmt::Debug for PCollection<T> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct("PCollection").field("id", &self.id).finish()
            }
        }

        pub(crate) trait POutput {
            fn pipeline(&self) -> &Pipeline;
            fn pcollection_ids(&self) -> HashMap<String, String>;
        }

        impl<T> POutput for PCollection<T> {
            fn pipeline(&self) -> &Pipeline {
                &self.pipeline
            }

            fn pcollection_ids(&self) -> HashMap<String, String> {
                HashMap::from([(String::from("main"), self.id.clone())])
            }
        }
    }

    pub(crate) mod internals {
        use super::values::PCollection;

        pub(crate) struct OutputDeclarer<'a> {
            pub(crate) declared: &'a mut Vec<String>,
        }

        impl OutputDeclarer<'_> {
            pub(crate) fn declare<T>(&mut self, tag: &str) -> PCollection<T> {
                self.declared.push(tag.to_string());
                PCollection::new(tag)
            }
        }

        pub(crate) struct Emitter<'a> {
            pub(crate) pushed: &'a mut Vec<Option<String>>,
        }

        impl Emitter<'_> {
            pub(crate) fn push<T>(self, tag: Option<&str>, _value: T) -> Result<(), String> {
                self.pushed.push(tag.map(str::to_string));
                Ok(())
            }
        }
    }

    pub(crate) mod transforms {
        use super::internals::{Emitter, OutputDeclarer};

        pub(crate) trait Outputs {
            type Collections;

            fn declare(outputs: &mut OutputDeclarer<'_>) -> Self::Collections;
            fn emit_to(self, emitter: Emitter<'_>) -> Result<(), String>;
        }
    }
}

/// Element type that deliberately omits `Debug`.
struct Opaque;

impl stub::coders::DefaultCoder for Opaque {}
impl stub::coders::DefaultCoder for u64 {}

#[derive(Outputs)]
#[beam(crate = "crate::stub")]
enum Split<T> {
    Main(u64),
    #[output(id = "custom_type")]
    Type(T),
}

#[test]
fn generated_collections_implements_debug_without_element_debug_bound() {
    let mut declared = Vec::new();
    let mut declarer = OutputDeclarer {
        declared: &mut declared,
    };
    let collections: SplitPCollections<Opaque> = Split::<Opaque>::declare(&mut declarer);
    assert_eq!(
        declared,
        vec![String::from("main"), String::from("custom_type")]
    );

    let formatted = format!("{collections:?}");
    assert_eq!(
        formatted,
        "SplitPCollections { main: PCollection { id: \"main\" }, type: PCollection { id: \"custom_type\" } }"
    );

    let _pipeline = collections.pipeline();
    let ids = collections.pcollection_ids();
    assert_eq!(ids.get("main").map(String::as_str), Some("main"));
    assert_eq!(
        ids.get("custom_type").map(String::as_str),
        Some("custom_type")
    );
    assert_eq!(ids.get("type"), None);

    let mut pushed = Vec::new();
    Split::<Opaque>::Main(1)
        .emit_to(Emitter {
            pushed: &mut pushed,
        })
        .unwrap();
    Split::<Opaque>::Type(Opaque)
        .emit_to(Emitter {
            pushed: &mut pushed,
        })
        .unwrap();
    assert_eq!(
        pushed,
        vec![
            Some(String::from("main")),
            Some(String::from("custom_type"))
        ]
    );
}
