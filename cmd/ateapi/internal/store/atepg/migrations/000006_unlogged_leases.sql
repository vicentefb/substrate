-- Copyright 2026 The Agent Substrate Authors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- +goose Up

-- leases holds short-lived (default 30s TTL) coordination leases acquired and
-- released on every actor lifecycle transition. Making the table UNLOGGED
-- eliminates WAL writes and WALWrite lock contention on the hot lease path.
-- On an unclean PostgreSQL crash or failover, PostgreSQL automatically
-- truncates UNLOGGED tables, which cleanly releases any stale leases whose
-- holders have lost database connectivity.
ALTER TABLE leases SET UNLOGGED;
