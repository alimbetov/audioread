import json
from pathlib import Path
from openapi_spec_validator import validate
from jsonschema import Draft202012Validator, FormatChecker
root=Path(__file__).resolve().parents[2]
def read(p): return json.loads((root/p).read_text())
api=read("docs/api/openapi.json")
validate(api)
rbac=read("docs/design/Q3-rbac.json")
trace=read("docs/design/Q5-traceability.json")
ops={o["operationId"]:(p,m,o) for p,methods in api["paths"].items() for m,o in methods.items()}
assert len(ops)==8
assert set(ops)==set(trace["operationCoverage"])
assert set(ops)=={x["operationId"] for x in rbac["operations"]}
for x in rbac["operations"]:
    p,m,o=ops[x["operationId"]]
    assert p==x["path"] and m==x["method"] and o["x-required-role"]==x["role"]
    assert o["x-priority"]=="P0"
for name in ("submitTranscription","retryTranscription","getTranscriptionResult","downloadTranscription"):
    assert "410" in ops[name][2]["responses"]
schemas=api["components"]["schemas"]
def validator(name):
    return Draft202012Validator({"$ref":"#/components/schemas/"+name,"components":{"schemas":schemas}},format_checker=FormatChecker())
key="550e8400-e29b-41d4-a716-446655440000"
v=validator("Submit")
assert v.is_valid({"idempotencyKey":key,"filePath":"lessons/a.mp3"})
assert not v.is_valid({"idempotencyKey":"invalid","filePath":"a"})
assert not v.is_valid({"idempotencyKey":key,"filePath":"a","bucket":"x"})
assert not v.is_valid({"idempotencyKey":key,"filePath":""})
a=validator("Admission")
assert a.is_valid({"idempotencyKey":key,"status":"PENDING","statusUrl":"/status"})
assert not a.is_valid({"idempotencyKey":key,"status":"INIT","statusUrl":"/status"})
assert not validator("Retry").is_valid({"reason":""})
s={"idempotencyKey":key,"status":"INIT","processingStage":None,"attemptCount":0,"retryCount":0,"createdAt":"2026-12-08T00:00:00Z","admittedAt":None,"startedAt":None,"completedAt":None,"failedAt":None,"nextAttemptAt":None,"diagnosticCode":None,"error":None,"resultAvailable":False}
assert validator("Status").is_valid(s)
assert not validator("Status").is_valid(dict(s,resultAvailable=True))
print("OpenAPI structure, 8 operations, RBAC/FAS links and schema examples PASS")
