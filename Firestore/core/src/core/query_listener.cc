/*
 * Copyright 2019 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "Firestore/core/src/core/query_listener.h"

#include <utility>
#include <vector>

#include "Firestore/core/src/model/document_set.h"
#include "Firestore/core/src/remote/retro_diagnostics.h"
#include "Firestore/core/src/util/hard_assert.h"
#include "Firestore/core/src/util/status.h"
#include "absl/types/optional.h"

namespace firebase {
namespace firestore {
namespace core {

using model::OnlineState;
using model::TargetId;
using util::Status;

namespace {

std::string QueryTrackingPath(const QueryOrPipeline& query_or_pipeline,
                              bool* is_document_out) {
  if (query_or_pipeline.IsPipeline()) {
    if (is_document_out) *is_document_out = false;
    return "__pipeline__";
  }
  const Query& query = query_or_pipeline.query();
  if (is_document_out) *is_document_out = query.IsDocumentQuery();
  if (query.collection_group()) {
    return "/[collection-group]/" + *query.collection_group();
  }
  return query.path().CanonicalString();
}

}  // namespace

std::shared_ptr<QueryListener> QueryListener::Create(
    QueryOrPipeline query,
    ListenOptions options,
    ViewSnapshotSharedListener&& listener) {
  return std::make_shared<QueryListener>(std::move(query), std::move(options),
                                         std::move(listener));
}

std::shared_ptr<QueryListener> QueryListener::Create(
    QueryOrPipeline query, ViewSnapshotSharedListener&& listener) {
  return Create(std::move(query), ListenOptions::DefaultOptions(),
                std::move(listener));
}

std::shared_ptr<QueryListener> QueryListener::Create(
    QueryOrPipeline query,
    ListenOptions options,
    util::StatusOrCallback<ViewSnapshot>&& listener) {
  auto event_listener =
      EventListener<ViewSnapshot>::Create(std::move(listener));
  return Create(std::move(query), std::move(options),
                std::move(event_listener));
}

std::shared_ptr<QueryListener> QueryListener::Create(
    QueryOrPipeline query, util::StatusOrCallback<ViewSnapshot>&& listener) {
  return Create(std::move(query), ListenOptions::DefaultOptions(),
                std::move(listener));
}

QueryListener::QueryListener(QueryOrPipeline query,
                             ListenOptions options,
                             ViewSnapshotSharedListener&& listener)
    : query_(std::move(query)),
      options_(std::move(options)),
      listener_(std::move(listener)) {
  if (query_.IsPipeline()) {
    query_ = QueryOrPipeline(query_.pipeline().WithListenOptions(options_));
  }
  if (!options_.wait_for_sync_when_online() &&
      remote::ListenerDiagnosticGeneration()) {
    created_at_ = remote::DiagnosticNow();
  }
}

QueryListener::~QueryListener() {
  UnregisterTracking();
}

void QueryListener::RegisterTracking() {
  if (registered_active_ || diagnostic_listener_id_ != 0 ||
      !listens_to_remote_store() || options_.wait_for_sync_when_online()) {
    return;
  }
  const bool track_active = remote::ReadTrackingEnabled();
  const uint64_t generation = remote::ListenerDiagnosticGeneration();
  if (!track_active && !generation) {
    return;
  }
  bool is_document = false;
  std::string path = QueryTrackingPath(query_, &is_document);
  if (track_active) {
    registered_active_ = true;
    remote::RegisterActiveListener(this, is_document, path);
  }
  if (generation) {
    diagnostic_generation_ = generation;
    diagnostic_listener_id_ = remote::NextDiagnosticID();
    const double started_at =
        created_at_ > 0 ? created_at_ : remote::DiagnosticNow();
    remote::EmitListenerDiagnostic(generation, diagnostic_listener_id_, "added",
                                   is_document ? "document" : "query", path,
                                   false, false, 0, started_at);
  }
}

void QueryListener::UnregisterTracking() {
  if (registered_active_) {
    registered_active_ = false;
    remote::UnregisterActiveListener(this);
  }
  if (diagnostic_listener_id_ != 0) {
    const uint64_t generation = diagnostic_generation_;
    const uint64_t listener_id = diagnostic_listener_id_;
    diagnostic_listener_id_ = 0;
    diagnostic_generation_ = 0;
    remote::EmitListenerDiagnostic(generation, listener_id, "removed", "", "",
                                   false, false, 0, 0);
  }
}

void QueryListener::EmitDiagnosticSnapshot(const ViewSnapshot& snapshot) {
  if (diagnostic_listener_id_ == 0 ||
      diagnostic_generation_ != remote::ListenerDiagnosticGeneration()) {
    return;
  }
  bool is_document = false;
  std::string path = QueryTrackingPath(query_, &is_document);
  remote::EmitListenerDiagnostic(
      diagnostic_generation_, diagnostic_listener_id_, "snapshot",
      is_document ? "document" : "query", path, snapshot.from_cache(),
      snapshot.has_pending_writes(),
      static_cast<int32_t>(snapshot.documents().size()),
      remote::DiagnosticNow());
}

bool QueryListener::OnViewSnapshot(ViewSnapshot snapshot) {
  HARD_ASSERT(
      !snapshot.document_changes().empty() || snapshot.sync_state_changed(),
      "We got a new snapshot with no changes?");
  bool raised_event = false;
  if (!options_.include_document_metadata_changes()) {
    // Remove the metadata-only changes.
    std::vector<DocumentViewChange> changes;
    for (const DocumentViewChange& change : snapshot.document_changes()) {
      if (change.type() != DocumentViewChange::Type::Metadata) {
        changes.push_back(change);
      }
    }

    snapshot = ViewSnapshot{snapshot.query_or_pipeline(),
                            snapshot.documents(),
                            snapshot.old_documents(),
                            std::move(changes),
                            snapshot.mutated_keys(),
                            snapshot.from_cache(),
                            snapshot.sync_state_changed(),
                            /*excludes_metadata_changes=*/true,
                            snapshot.has_cached_results()};
  }

  if (!raised_initial_event_) {
    if (ShouldRaiseInitialEvent(snapshot, online_state_)) {
      RaiseInitialEvent(snapshot);
      raised_event = true;
    }
  } else if (ShouldRaiseEvent(snapshot)) {
    EmitDiagnosticSnapshot(snapshot);
    listener_->OnEvent(snapshot);
    raised_event = true;
  } else if (snapshot.sync_state_changed()) {
    // Emit cache <-> server metadata transitions for admin diagnostics even
    // when includeMetadataChanges is false and the app callback is skipped.
    EmitDiagnosticSnapshot(snapshot);
  }

  snapshot_ = std::move(snapshot);
  return raised_event;
}

void QueryListener::OnError(Status error) {
  if (remote::ErrorTrackingEnabled()) {
    bool is_document = false;
    std::string path = QueryTrackingPath(query_, &is_document);
    const char* operation = options_.wait_for_sync_when_online()
                                ? (is_document ? "getDocument" : "getDocuments")
                                : "addSnapshotListener";
    remote::EmitFirestoreError(is_document ? "document" : "query", operation,
                               path, static_cast<int32_t>(error.code()),
                               error.error_message());
  }
  listener_->OnEvent(std::move(error));
}

/**
 * Returns whether a snapshot was raised.
 */
bool QueryListener::OnOnlineStateChanged(OnlineState online_state) {
  online_state_ = online_state;
  bool raised_event = false;
  if (snapshot_.has_value() && !raised_initial_event_ &&
      ShouldRaiseInitialEvent(snapshot_.value(), online_state)) {
    RaiseInitialEvent(snapshot_.value());
    raised_event = true;
  }
  return raised_event;
}

bool QueryListener::ShouldRaiseInitialEvent(const ViewSnapshot& snapshot,
                                            OnlineState online_state) const {
  HARD_ASSERT(!raised_initial_event_,
              "Determining whether to raise initial event, but already had "
              "first event.");

  // Always raise the first event when we're synced
  if (!snapshot.from_cache()) {
    return true;
  }

  // Always raise first event if listening to cache
  if (!listens_to_remote_store()) {
    return true;
  }

  // NOTE: We consider OnlineState::Unknown as online (it should become Offline
  // or Online if we wait long enough).
  bool maybe_online = online_state != OnlineState::Offline;

  // Don't raise the event if we're online, aren't synced yet (checked
  // above) and are waiting for a sync.
  if (options_.wait_for_sync_when_online() && maybe_online) {
    HARD_ASSERT(snapshot.from_cache(),
                "Waiting for sync, but snapshot is not from cache.");
    return false;
  }

  // Raise data from cache if we have any documents, have cached results before,
  // or we are offline.
  return !snapshot.documents().empty() || snapshot.has_cached_results() ||
         online_state == OnlineState::Offline;
}

bool QueryListener::ShouldRaiseEvent(const ViewSnapshot& snapshot) const {
  // We don't need to handle include_document_metadata_changes() here because
  // the Metadata only changes have already been stripped out if needed. At this
  // point the only changes we will see are the ones we should propagate.
  if (!snapshot.document_changes().empty()) {
    return true;
  }

  bool has_pending_writes_changed =
      snapshot_.has_value() &&
      snapshot_.value().has_pending_writes() != snapshot.has_pending_writes();
  if (snapshot.sync_state_changed() || has_pending_writes_changed) {
    return options_.include_query_metadata_changes();
  }

  // Generally we should have hit one of the cases above, but it's possible to
  // get here if there were only metadata document changes and they got stripped
  // out.
  return false;
}

void QueryListener::RaiseInitialEvent(const ViewSnapshot& snapshot) {
  HARD_ASSERT(!raised_initial_event_,
              "Trying to raise initial events for second time");

  ViewSnapshot modified_snapshot = ViewSnapshot::FromInitialDocuments(
      snapshot.query_or_pipeline(), snapshot.documents(),
      snapshot.mutated_keys(), snapshot.from_cache(),
      snapshot.excludes_metadata_changes(), snapshot.has_cached_results());
  raised_initial_event_ = true;
  EmitDiagnosticSnapshot(modified_snapshot);
  listener_->OnEvent(std::move(modified_snapshot));
}

}  // namespace core
}  // namespace firestore
}  // namespace firebase
