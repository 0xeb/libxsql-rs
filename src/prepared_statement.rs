// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
//
// This file is licensed under the Human-Origin Source License v1.0.
// See LICENSE.

//! Experimental pre-allocated local result publication primitive.
//!
//! Mirrors C++ `xsql::experimental::PreparedStatementFrame` (`prepared_statement.hpp`).
//! Access to a frame and its writers must be serialized by the caller.

use crate::bound_query::encode_base64;
use crate::statement_extensions::{
    STATEMENT_EXTENSIONS_MAX_BYTES, STATEMENT_EXTENSIONS_MAX_NAMESPACES, StatementExtensions,
    is_bounded_extension_json, is_valid_extension_name,
};
use serde_json::{Map, Value, json};
use std::cell::RefCell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::sync::Arc;

/// Status returned by [`PreparedStatementFrame`], [`PreparedOpaqueWriter`], and
/// [`adopt_frozen_extensions`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PreparedStatus {
    /// Operation succeeded.
    Ok,
    /// Frame has not been initialized yet.
    Uninitialized,
    /// Frame, slot, or destination is not in a valid state for this operation.
    InvalidState,
    /// Value or namespace lookup is invalid.
    InvalidValue,
    /// Namespace is already reserved or occupied.
    DuplicateNamespace,
    /// Allocation failure during preparation.
    AllocationFailure,
    /// Aggregate extension budget (namespaces, depth, nodes, or 64 KiB JSON) exceeded.
    AggregateLimit,
    /// Payload exceeds the slot's reserved capacity or maximum byte limit.
    CapacityExceeded,
    /// Invalid byte buffer supplied.
    InvalidBytes,
    /// Frame layout was sealed by an earlier [`PreparedStatementFrame::arm`].
    Sealed,
    /// Writer handle is already bound to a slot.
    WriterInUse,
    /// Writer authority was revoked (finished, aborted, run ended, or frame dropped).
    Revoked,
}

/// Lifecycle phase of a prepared opaque slot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PreparedSlotState {
    /// No slot with that namespace exists in this frame.
    Missing,
    /// Slot is reserved and waiting to be armed.
    Prepared,
    /// Slot is armed and its writer is active (dispatch not yet marked).
    Armed,
    /// Writer marked possible external dispatch via [`PreparedOpaqueWriter::begin_dispatch`].
    DispatchPossible,
    /// Writer completed cleanly via [`PreparedOpaqueWriter::finish`].
    Finished,
    /// Writer aborted or dropped before dispatch was marked.
    AbortedBeforeDispatch,
    /// Writer aborted or dropped after dispatch was marked possible.
    Uncertain,
}

/// Terminal outer execution outcome recorded by [`PreparedStatementFrame::run`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PreparedOuterOutcome {
    /// Frame has not run yet.
    #[default]
    Ready,
    /// Executor callback is currently running.
    Running,
    /// Executor callback returned `true`.
    Success,
    /// Executor callback returned `false`.
    SqlError,
    /// Executor callback panicked.
    ExecutorException,
}

struct Slot {
    name: String,
    raw: Vec<u8>,
    epoch: u64,
    phase: PreparedSlotState,
}

struct State {
    values: Value,
    slots: Vec<Slot>,
    owner_alive: bool,
    sealed: bool,
    exported: bool,
    outer: PreparedOuterOutcome,
}

impl State {
    fn new(values: Value) -> Self {
        Self {
            values,
            slots: Vec::new(),
            owner_alive: true,
            sealed: false,
            exported: false,
            outer: PreparedOuterOutcome::Ready,
        }
    }

    fn find_slot(&self, name: &str) -> Option<usize> {
        self.slots.iter().position(|slot| slot.name == name)
    }

    fn admitted(&self, candidate: &Value) -> bool {
        let mut budget = candidate.clone();
        if let Value::Object(map) = &mut budget {
            for slot in &self.slots {
                if let Some(Value::Object(wrapper)) = map.get_mut(&slot.name) {
                    wrapper.insert("used_bytes".to_string(), json!(slot.raw.len()));
                }
            }
        }
        let Some(map) = budget.as_object() else {
            return false;
        };
        if map.len() > STATEMENT_EXTENSIONS_MAX_NAMESPACES {
            return false;
        }
        for (k, v) in map {
            if !is_valid_extension_name(k) || !v.is_object() {
                return false;
            }
        }
        let mut nodes = 0usize;
        let mut bytes = 0usize;
        if !is_bounded_extension_json(&budget, 1, &mut nodes, &mut bytes) {
            return false;
        }
        serde_json::to_string(&budget)
            .is_ok_and(|rendered| rendered.len() <= STATEMENT_EXTENSIONS_MAX_BYTES)
    }

    fn encode_slot(&mut self, index: usize, payload: &[u8]) {
        let slot = &mut self.slots[index];
        slot.raw[..payload.len()].copy_from_slice(payload);
        slot.raw[payload.len()..].fill(0);
        let encoded = encode_base64(&slot.raw);
        let name = slot.name.clone();
        if let Value::Object(map) = &mut self.values
            && let Some(Value::Object(wrapper)) = map.get_mut(&name)
        {
            wrapper.insert("data".to_string(), Value::String(encoded));
            wrapper.insert("used_bytes".to_string(), json!(payload.len()));
        }
    }

    fn revoke_slot(slot: &mut Slot) {
        if slot.phase == PreparedSlotState::Armed
            || slot.phase == PreparedSlotState::DispatchPossible
        {
            slot.phase = if slot.phase == PreparedSlotState::DispatchPossible {
                PreparedSlotState::Uncertain
            } else {
                PreparedSlotState::AbortedBeforeDispatch
            };
            slot.epoch += 1;
        }
    }

    fn revoke_all(&mut self) {
        for slot in &mut self.slots {
            Self::revoke_slot(slot);
        }
    }
}

/// Terminal immutable handle minted once by [`PreparedStatementFrame::freeze`].
#[derive(Debug, Default)]
pub struct FrozenStatementExtensions {
    values: Option<Arc<Value>>,
    outcome: PreparedOuterOutcome,
}

impl FrozenStatementExtensions {
    /// Create an empty token ready to receive [`PreparedStatementFrame::freeze`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if no frame has frozen extensions into this token.
    pub fn is_empty(&self) -> bool {
        self.values.is_none()
    }

    /// Alias for [`Self::is_empty`].
    pub fn empty(&self) -> bool {
        self.is_empty()
    }

    /// Borrow the frozen extensions JSON object, if populated.
    pub fn value(&self) -> Option<&Value> {
        self.values.as_deref()
    }

    /// Outer execution outcome recorded when this token was frozen.
    pub fn outcome(&self) -> PreparedOuterOutcome {
        self.outcome
    }
}

/// Transfer `source` into an empty, non-frozen `destination` without copying
/// the JSON tree. Failure leaves both `destination` and `source` intact.
pub fn adopt_frozen_extensions(
    destination: &mut StatementExtensions,
    source: &mut FrozenStatementExtensions,
) -> PreparedStatus {
    let Some(values) = source.values.as_ref() else {
        return PreparedStatus::InvalidState;
    };
    if destination.is_frozen() || !destination.is_empty() {
        return PreparedStatus::InvalidState;
    }
    if !destination.adopt_frozen_arc(Arc::clone(values)) {
        return PreparedStatus::InvalidState;
    }
    source.values = None;
    source.outcome = PreparedOuterOutcome::Ready;
    PreparedStatus::Ok
}

/// Single-slot writer handle armed by [`PreparedStatementFrame::arm`].
///
/// Dropping an active writer revokes it via [`Self::abort`], marking the slot
/// `AbortedBeforeDispatch` or `Uncertain`.
#[derive(Default)]
pub struct PreparedOpaqueWriter {
    state: Option<Rc<RefCell<State>>>,
    index: usize,
    epoch: u64,
}

impl PreparedOpaqueWriter {
    /// Create an unbound writer handle ready to be armed.
    pub fn new() -> Self {
        Self::default()
    }

    fn with_active<F>(&self, f: F) -> PreparedStatus
    where
        F: FnOnce(&mut State, usize) -> PreparedStatus,
    {
        let Some(state_rc) = self.state.as_ref() else {
            return PreparedStatus::Revoked;
        };
        let mut state = state_rc.borrow_mut();
        if !state.owner_alive {
            return PreparedStatus::Revoked;
        }
        let Some(slot) = state.slots.get(self.index) else {
            return PreparedStatus::Revoked;
        };
        if slot.epoch != self.epoch
            || (slot.phase != PreparedSlotState::Armed
                && slot.phase != PreparedSlotState::DispatchPossible)
        {
            return PreparedStatus::Revoked;
        }
        f(&mut state, self.index)
    }

    /// Mark that external provider dispatch may occur. Must precede any effect.
    pub fn begin_dispatch(&mut self) -> PreparedStatus {
        self.with_active(|state, index| {
            let slot = &mut state.slots[index];
            if slot.phase != PreparedSlotState::Armed {
                return PreparedStatus::InvalidState;
            }
            slot.phase = PreparedSlotState::DispatchPossible;
            PreparedStatus::Ok
        })
    }

    /// Overwrite the slot's fixed-capacity opaque payload with `bytes`.
    pub fn publish(&mut self, bytes: &[u8]) -> PreparedStatus {
        self.with_active(|state, index| {
            if bytes.len() > state.slots[index].raw.len() {
                return PreparedStatus::CapacityExceeded;
            }
            state.encode_slot(index, bytes);
            PreparedStatus::Ok
        })
    }

    /// Mark the slot finished and revoke further writes on this writer.
    pub fn finish(&mut self) -> PreparedStatus {
        self.with_active(|state, index| {
            let slot = &mut state.slots[index];
            slot.phase = PreparedSlotState::Finished;
            slot.epoch += 1;
            PreparedStatus::Ok
        })
    }

    /// Revoke this writer, classifying the slot as `AbortedBeforeDispatch` or
    /// `Uncertain` (retaining the last published payload).
    pub fn abort(&mut self) -> PreparedStatus {
        self.with_active(|state, index| {
            State::revoke_slot(&mut state.slots[index]);
            PreparedStatus::Ok
        })
    }
}

impl Drop for PreparedOpaqueWriter {
    fn drop(&mut self) {
        let _ = self.abort();
    }
}

/// Caller-owned pre-allocated result publication frame.
#[derive(Default)]
pub struct PreparedStatementFrame {
    state: Option<Rc<RefCell<State>>>,
}

impl PreparedStatementFrame {
    /// Create an uninitialized frame.
    pub fn new() -> Self {
        Self::default()
    }

    /// Initialize an empty frame.
    pub fn initialize(&mut self) -> PreparedStatus {
        if self.state.is_some() {
            return PreparedStatus::InvalidState;
        }
        self.state = Some(Rc::new(RefCell::new(State::new(Value::Object(Map::new())))));
        PreparedStatus::Ok
    }

    /// Initialize a frame from an existing [`StatementExtensions`] baseline.
    pub fn initialize_with_baseline(&mut self, baseline: &StatementExtensions) -> PreparedStatus {
        if self.state.is_some() {
            return PreparedStatus::InvalidState;
        }
        let mut nodes = 0usize;
        let mut bytes = 0usize;
        if !is_bounded_extension_json(baseline.value(), 1, &mut nodes, &mut bytes) {
            return PreparedStatus::AggregateLimit;
        }
        self.state = Some(Rc::new(RefCell::new(State::new(baseline.value().clone()))));
        PreparedStatus::Ok
    }

    /// Add or update a plain extension namespace before sealing.
    pub fn set(&mut self, name: &str, value: Value) -> PreparedStatus {
        let Some(state_rc) = self.state.as_ref() else {
            return PreparedStatus::Uninitialized;
        };
        let mut state = state_rc.borrow_mut();
        if state.sealed {
            return PreparedStatus::Sealed;
        }
        if !is_valid_extension_name(name) {
            return PreparedStatus::AggregateLimit;
        }
        if !value.is_object() {
            return PreparedStatus::InvalidValue;
        }
        if state.find_slot(name).is_some() {
            return PreparedStatus::DuplicateNamespace;
        }
        let mut nodes = 0usize;
        let mut bytes = 0usize;
        if !is_bounded_extension_json(&value, 2, &mut nodes, &mut bytes) {
            return PreparedStatus::AggregateLimit;
        }
        let mut pending = state.values.clone();
        if let Value::Object(map) = &mut pending {
            map.insert(name.to_string(), value);
        }
        if !state.admitted(&pending) {
            return PreparedStatus::AggregateLimit;
        }
        state.values = pending;
        PreparedStatus::Ok
    }

    /// Reserve a fixed-capacity opaque base64 slot before sealing.
    pub fn prepare_opaque(
        &mut self,
        name: &str,
        capacity: usize,
        initial: &[u8],
    ) -> PreparedStatus {
        let Some(state_rc) = self.state.as_ref() else {
            return PreparedStatus::Uninitialized;
        };
        let mut state = state_rc.borrow_mut();
        if state.sealed {
            return PreparedStatus::Sealed;
        }
        if !is_valid_extension_name(name) {
            return PreparedStatus::AggregateLimit;
        }
        if initial.len() > capacity || capacity > STATEMENT_EXTENSIONS_MAX_BYTES {
            return PreparedStatus::CapacityExceeded;
        }
        if state
            .values
            .as_object()
            .is_some_and(|map| map.contains_key(name))
        {
            return PreparedStatus::DuplicateNamespace;
        }
        let extent = 4 * capacity.div_ceil(3);
        let mut pending = state.values.clone();
        let mut wrapper = Map::new();
        wrapper.insert("encoding".to_string(), Value::String("base64".to_string()));
        wrapper.insert("used_bytes".to_string(), json!(capacity));
        wrapper.insert("data".to_string(), Value::String("A".repeat(extent)));
        if let Value::Object(map) = &mut pending {
            map.insert(name.to_string(), Value::Object(wrapper));
        }
        if !state.admitted(&pending) {
            return PreparedStatus::AggregateLimit;
        }
        let slot_index = state.slots.len();
        state.slots.push(Slot {
            name: name.to_string(),
            raw: vec![0u8; capacity],
            epoch: 1,
            phase: PreparedSlotState::Prepared,
        });
        state.values = pending;
        state.encode_slot(slot_index, initial);
        PreparedStatus::Ok
    }

    /// Arm a prepared slot into `writer` and seal the frame's layout.
    pub fn arm(&mut self, name: &str, writer: &mut PreparedOpaqueWriter) -> PreparedStatus {
        let Some(state_rc) = self.state.as_ref() else {
            return PreparedStatus::Uninitialized;
        };
        let mut state = state_rc.borrow_mut();
        if state.outer != PreparedOuterOutcome::Ready
            && state.outer != PreparedOuterOutcome::Running
        {
            return PreparedStatus::InvalidState;
        }
        if writer.state.is_some() {
            return PreparedStatus::WriterInUse;
        }
        let Some(index) = state.find_slot(name) else {
            return PreparedStatus::InvalidValue;
        };
        if state.slots[index].phase != PreparedSlotState::Prepared {
            return PreparedStatus::InvalidState;
        }
        state.sealed = true;
        state.slots[index].phase = PreparedSlotState::Armed;
        let epoch = state.slots[index].epoch;
        drop(state);
        writer.state = Some(Rc::clone(state_rc));
        writer.index = index;
        writer.epoch = epoch;
        PreparedStatus::Ok
    }

    /// Clone the current extension JSON tree, or `None` if uninitialized.
    pub fn extensions(&self) -> Option<Value> {
        self.state
            .as_ref()
            .map(|state| state.borrow().values.clone())
    }

    /// Query the current phase of slot `name`.
    pub fn slot_state(&self, name: &str) -> PreparedSlotState {
        let Some(state_rc) = self.state.as_ref() else {
            return PreparedSlotState::Missing;
        };
        let state = state_rc.borrow();
        state
            .find_slot(name)
            .map_or(PreparedSlotState::Missing, |index| state.slots[index].phase)
    }

    /// Current outer outcome recorded by this frame.
    pub fn outcome(&self) -> PreparedOuterOutcome {
        self.state
            .as_ref()
            .map_or(PreparedOuterOutcome::Ready, |state| state.borrow().outer)
    }

    /// Run `executor` once inside a panic fence, revoking all unfinished
    /// writers on exit.
    pub fn run<F>(&mut self, executor: F) -> PreparedStatus
    where
        F: FnOnce(&mut Self) -> bool,
    {
        let Some(state_rc) = self.state.as_ref() else {
            return PreparedStatus::Uninitialized;
        };
        {
            let mut state = state_rc.borrow_mut();
            if !state.sealed || state.outer != PreparedOuterOutcome::Ready {
                return PreparedStatus::InvalidState;
            }
            state.outer = PreparedOuterOutcome::Running;
        }
        let state_rc = Rc::clone(state_rc);
        let outcome = match catch_unwind(AssertUnwindSafe(|| executor(self))) {
            Ok(true) => PreparedOuterOutcome::Success,
            Ok(false) => PreparedOuterOutcome::SqlError,
            Err(_) => PreparedOuterOutcome::ExecutorException,
        };
        let mut state = state_rc.borrow_mut();
        state.outer = outcome;
        state.revoke_all();
        PreparedStatus::Ok
    }

    /// Export a sealed terminal frame once into an empty [`FrozenStatementExtensions`].
    pub fn freeze(&mut self, output: &mut FrozenStatementExtensions) -> PreparedStatus {
        let Some(state_rc) = self.state.as_ref() else {
            return PreparedStatus::Uninitialized;
        };
        let mut state = state_rc.borrow_mut();
        if !state.sealed
            || state.exported
            || !output.is_empty()
            || state.outer == PreparedOuterOutcome::Ready
            || state.outer == PreparedOuterOutcome::Running
        {
            return PreparedStatus::InvalidState;
        }
        output.values = Some(Arc::new(state.values.clone()));
        output.outcome = state.outer;
        state.exported = true;
        PreparedStatus::Ok
    }
}

impl Drop for PreparedStatementFrame {
    fn drop(&mut self) {
        if let Some(state_rc) = self.state.as_ref() {
            let mut state = state_rc.borrow_mut();
            state.revoke_all();
            state.owner_alive = false;
        }
    }
}
