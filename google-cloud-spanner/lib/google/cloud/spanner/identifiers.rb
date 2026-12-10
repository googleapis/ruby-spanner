# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

module Google
  module Cloud
    module Spanner
      ##
      # @private Helper module for validating Spanner identifier strings.
      module Identifiers
        # Matches a plain dot-separated table path where each segment is an
        # unquoted identifier ([A-Za-z_][A-Za-z0-9_]*) or wrapped in one
        # matching pair of backticks (GoogleSQL) or double quotes (PostgreSQL),
        # without mixing quote styles across segments.
        TABLE_NAME_PATTERN = /\A(?:
          (?:[A-Za-z_][A-Za-z0-9_]*|`[A-Za-z_][A-Za-z0-9_]*`)
          (?:\.(?:[A-Za-z_][A-Za-z0-9_]*|`[A-Za-z_][A-Za-z0-9_]*`))*
          |
          (?:[A-Za-z_][A-Za-z0-9_]*|"[A-Za-z_][A-Za-z0-9_]*")
          (?:\.(?:[A-Za-z_][A-Za-z0-9_]*|"[A-Za-z_][A-Za-z0-9_]*"))*
        )\z/x

        ##
        # @private
        # Validates a table path for `fields_for` queries.
        #
        # @param [String, Symbol] table The table name or dot-separated path.
        # @return [String] The validated table path string.
        # @raise [ArgumentError] If `table` is not a plain table path.
        def self.validate_table_name table
          table_name = table.to_s
          unless TABLE_NAME_PATTERN.match? table_name
            raise ArgumentError,
                  "table must be a valid table name or dot-separated table path."
          end
          table_name
        end
      end
    end
  end
end
