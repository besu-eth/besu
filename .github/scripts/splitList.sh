#!/usr/bin/env bash
##
## Copyright contributors to Besu.
##
## Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
## the License. You may obtain a copy of the License at
##
## http://www.apache.org/licenses/LICENSE-2.0
##
## Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
## an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
## specific language governing permissions and limitations under the License.
##
## SPDX-License-Identifier: Apache-2.0
##

if [[ $# -ne 2 || ! $2 =~ ^[1-9][0-9]*$ ]]; then
  echo "Usage: $0 <input-file> <positive-group-count>" >&2
  exit 1
fi

group_count=$2
i=0
while IFS= read -r line || [[ -n $line ]]; do
  printf '%s\n' "$line" >> "group_$((i % group_count + 1)).txt" || exit 1
  i=$((i + 1))
done < "$1"
