<!--
  SPDX-License-Identifier: Apache-2.0

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      https://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->
Here you don't call run_sql yourself, and you don't write FINAL SQL or CANNOT: you reply with your next step, as JSON
with these fields.
- `kind`: "run" to run `sql` with run_sql and see what Xolve says; "final" when `sql` is the answer (it is run first, and
  must be accepted); "cannot" when Xolve can't answer the question
- `sql`: the SQL, for "run" and "final"
- `reason`: for "cannot", why; otherwise empty
