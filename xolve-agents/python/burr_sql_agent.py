#  SPDX-License-Identifier: Apache-2.0
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""
The SQL agent on Apache Burr: a state machine of three actions. draft asks the model for its next step; check has Xolve
run it, over Arrow Flight, with no model; then a transition goes back to draft, with Xolve's reason in the state, or on to
done. Burr's tracker records every step, with the state before and after, for its UI.

    python burr_sql_agent.py <flight location> <resources dir> <tracking dir> <model> <limit> <id> <question>

prints the answer as JSON on its last line. The prompt, the steps and what the model is told are the same as for the other
frameworks (SqlAgentBench); Xolve is the same too, behind its Flight service.
"""
import json
import re
import sys
import time
import urllib.request

import pyarrow as pa
import pyarrow.flight as flight
from burr.core import ApplicationBuilder, State, action, default, expr

OLLAMA = "http://localhost:11434/api/chat"
# the step's fields, which the prompt describes (steps.md)
STEP_SCHEMA = {
    "type": "object",
    "properties": {"kind": {"type": "string", "enum": ["run", "final", "cannot"]},
                   "sql": {"type": "string"}, "reason": {"type": "string"}},
    "required": ["kind", "sql", "reason"],
}


def normal(sql: str) -> str:
    return " ".join(sql.strip().rstrip(";").split())


def for_model(table) -> str:
    """what run_sql tells the model, as SqlAgentBench.forModel does"""
    rows = table.to_pylist()
    lines = [f"{len(rows)} row(s). Columns: {', '.join(table.column_names)}"]
    for row in rows[:20]:
        lines.append(" | ".join(f"{v:.6g}" if isinstance(v, float) else ("null" if v is None else str(v)) for v in row.values()))
    if len(rows) > 20:
        lines.append("...")
    return "\n".join(lines)


def refusal(e: Exception) -> str:
    """the first line of the reason Xolve gave, as SqlAgentBench.refusalOf has it, without Flight's wrapping"""
    text = str(e).split("with message: ", 1)[-1].splitlines()[0]
    text = text.split(". Detail:")[0].split(". gRPC client debug context")[0]
    text = re.sub(r"^[a-z]+(\.[a-zA-Z$]+)+: ", "", text)
    text = re.sub(r"From line \d+, column \d+ to line \d+, column \d+: ", "", text)
    return text.replace("Xolve can't run this: ", "")


class Xolve:
    def __init__(self, location: str):
        self.client = flight.connect(location)

    def run(self, sql: str):
        info = self.client.get_flight_info(flight.FlightDescriptor.for_command(sql))
        return self.client.do_get(info.endpoints[0].ticket).read_all()


def step_prompt(prompt: str, steps: str, question: str, trail: list) -> str:
    """as SqlAgentBench.stepPrompt"""
    parts = [prompt, steps, f"Question: {question}"]
    if trail:
        parts.append("What you have run so far, and what Xolve said:")
        for i, t in enumerate(trail):
            said = "\n".join("   " + line for line in t["said"].splitlines())
            parts.append(f"{i + 1}. {t['sql']}\n{said}")
    return "\n\n".join(parts)


def ask_model(model: str, text: str) -> dict:
    # JSON mode, not STEP_SCHEMA: held to the schema, qwen3:8b can repeat itself until Ollama aborts it
    body = json.dumps({"model": model, "stream": False, "think": False, "format": "json",
                       "options": {"temperature": 0, "num_predict": 600},
                       "messages": [{"role": "user", "content": text}]}).encode()
    request = urllib.request.Request(OLLAMA, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=180) as response:
        reply = json.loads(response.read())["message"]["content"]
    try:
        return json.loads(reply)
    except json.JSONDecodeError:
        return {"kind": "run", "sql": "", "reason": f"not JSON: {reply[:200]}"}


def build(xolve: Xolve, prompt: str, steps: str, model: str, limit: int, tracking: str, app_id: str, question: str):
    @action(reads=["question", "trail"], writes=["step"])
    def draft(state: State) -> State:
        step = ask_model(model, step_prompt(prompt, steps, state["question"], state["trail"]))
        return state.update(step=step)

    @action(reads=["step", "trail", "attempts", "refusals", "steps"], writes=["trail", "attempts", "refusals", "steps", "next", "sql", "cannot"])
    def check(state: State) -> State:
        step = state["step"]
        kind = (step.get("kind") or "").strip().lower()
        trail, attempts, refusals, steps = list(state["trail"]), state["attempts"], state["refusals"], state["steps"] + 1
        if kind == "cannot":
            return state.update(next="done", cannot=step.get("reason") or "no reason given")
        sql = normal(step.get("sql") or "")
        ran = next((t for t in trail if t["sql"] == sql and not t.get("repeat")), None) if sql else None
        if sql and ran is None and attempts < limit:
            attempts += 1
            try:
                said, ok = for_model(xolve.run(sql)), True
            except (flight.FlightError, pa.ArrowInvalid) as e:  # a refusal is INVALID_ARGUMENT, which pyarrow raises as ArrowInvalid
                said, ok = f"REFUSED by Xolve: {refusal(e)}", False
                refusals += 1
            ran = {"sql": sql, "ok": ok, "said": said,
                   "result": said.split(".")[0] if ok else "refused: " + said.removeprefix("REFUSED by Xolve: ")}
            trail.append(ran)
        elif ran is not None:
            # the same query again: say so, as SqlAgentBench.tool does, without running it
            advice = "use its rows, or give your answer." if ran["ok"] else "write it another way, as the reason says, or say Xolve cannot."
            trail.append({**ran, "said": f"You ran this exact query before: {ran['result']}. Don't run it again: {advice}", "repeat": True})
            ran = None if kind != "final" else ran
        state = state.update(trail=trail, attempts=attempts, refusals=refusals, steps=steps)
        if kind == "final" and ran is not None and ran["ok"]:
            return state.update(next="done", sql=sql)
        if attempts >= limit or steps >= 2 * limit:
            return state.update(next="done", cannot=f"no answer in {limit} queries")
        return state.update(next="draft")

    @action(reads=["sql", "cannot"], writes=[])
    def done(state: State) -> State:
        return state

    return (ApplicationBuilder()
            .with_actions(draft=draft, check=check, done=done)
            .with_transitions(("draft", "check"),
                              ("check", "draft", expr("next == 'draft'")),
                              ("check", "done", default))
            .with_state(question=question, trail=[], attempts=0, refusals=0, steps=0, step=None, next=None, sql=None, cannot=None)
            .with_entrypoint("draft")
            .with_identifiers(app_id=app_id)
            .with_tracker("local", project="xolve-sql-agent", params={"storage_dir": tracking})
            .build())


def main(argv):
    location, resources, tracking, model, limit, qid, question = argv[1:8]
    with open(f"{resources}/prompt.md") as f:
        prompt = f.read()
    with open(f"{resources}/steps.md") as f:
        steps = f.read()
    t = time.monotonic()
    app = build(Xolve(location), prompt, steps, model, int(limit), tracking, f"{qid}-{int(time.time())}", question)
    _, _, state = app.run(halt_after=["done"])
    millis = int((time.monotonic() - t) * 1000)
    trail = [{k: x[k] for k in ("sql", "ok", "result", "said", "repeat") if k in x} for x in state["trail"]]
    print(json.dumps({"id": qid, "sql": state["sql"], "cannot": state["cannot"], "attempts": state["attempts"],
                      "refusals": state["refusals"], "millis": millis, "trail": trail, "steps": app.sequence_id}))


if __name__ == "__main__":
    main(sys.argv)
