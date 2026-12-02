mod harness;
mod inline;
mod rows;

include!(concat!(env!("OUT_DIR"), "/testkit.rs"));
