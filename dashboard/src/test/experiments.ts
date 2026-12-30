// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

// Responses captured from a seeded `spurdb start-server`.

export const runs = {
  "rows": [
    {
      "run_id": "baseline",
      "name": "baseline",
      "description": null,
      "dataset_id": "qa",
      "dataset_version": 1,
      "updated_at": "2026-12-30T19:54:42.522681Z",
      "configuration": {
        "model": "small",
        "temperature": 0
      },
      "status": "COMPLETED",
      "created_at": "2026-12-30T19:54:41.698110Z",
      "started_at": null,
      "finished_at": null,
      "revision": 2,
      "counts": {
        "missing": 0,
        "members": 5,
        "succeeded": 3,
        "failed": 1,
        "skipped": 1,
        "running": 0
      }
    },
    {
      "run_id": "candidate",
      "name": "candidate",
      "description": null,
      "dataset_id": "qa",
      "dataset_version": 1,
      "updated_at": "2026-12-30T19:54:41.772932Z",
      "configuration": {
        "model": "large",
        "temperature": 0
      },
      "status": "RUNNING",
      "created_at": "2026-12-30T19:54:41.772932Z",
      "started_at": null,
      "finished_at": null,
      "revision": 1,
      "counts": {
        "missing": 1,
        "members": 5,
        "succeeded": 2,
        "failed": 1,
        "skipped": 0,
        "running": 1
      }
    },
    {
      "run_id": "other",
      "name": "other",
      "description": null,
      "dataset_id": "qa",
      "dataset_version": 2,
      "updated_at": "2026-12-30T19:54:41.862353Z",
      "configuration": {
        "model": "small",
        "temperature": 0
      },
      "status": "RUNNING",
      "created_at": "2026-12-30T19:54:41.862353Z",
      "started_at": null,
      "finished_at": null,
      "revision": 1,
      "counts": {
        "missing": 6,
        "members": 6,
        "succeeded": 0,
        "failed": 0,
        "skipped": 0,
        "running": 0
      }
    }
  ],
  "next_cursor": null
};

export const run = {
  "run_id": "baseline",
  "name": "baseline",
  "description": null,
  "dataset_id": "qa",
  "dataset_version": 1,
  "updated_at": "2026-12-30T19:54:42.522681Z",
  "configuration": {
    "model": "small",
    "temperature": 0
  },
  "status": "COMPLETED",
  "created_at": "2026-12-30T19:54:41.698110Z",
  "started_at": null,
  "finished_at": null,
  "revision": 2,
  "counts": {
    "missing": 0,
    "members": 5,
    "succeeded": 3,
    "failed": 1,
    "skipped": 1,
    "running": 0
  }
};

export const baseResults = {
  "rows": [
    {
      "run_id": "baseline",
      "result_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
      "item_id": "q1",
      "item_revision": 1,
      "item_revision_id": "3139ee5d6a53958434c4f726a486f1753958a04443fce0a032643273bafc12fb",
      "attempt": 2,
      "status": "SUCCEEDED",
      "input": {
        "q": "capital of France"
      },
      "actual_output": "Paris",
      "skip_reason": null,
      "trace_id": "00000000000000000000000000000001",
      "span_id": "000000000000000c",
      "started_at": "2026-12-30T19:53:42.000000Z",
      "finished_at": "2026-12-30T19:53:44.000000Z",
      "updated_at": "2026-12-30T19:54:42.339710Z",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.339710Z",
      "expected_output": "Paris"
    },
    {
      "run_id": "baseline",
      "result_id": "176ee7b25060b78880f90ce41d04e18eeef35c80499e7f77caa59788b8e2ebb9",
      "item_id": "q4",
      "item_revision": 1,
      "item_revision_id": "f4f08b59817609e28b306feadd53f1f6dea8029d44f8b8215a230641b39e9124",
      "attempt": 1,
      "status": "FAILED",
      "input": {
        "q": "10/0"
      },
      "updated_at": "2026-12-30T19:54:42.339710Z",
      "skip_reason": null,
      "trace_id": null,
      "span_id": null,
      "started_at": null,
      "finished_at": null,
      "error": {
        "type": "ZeroDivisionError"
      },
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.339710Z"
    },
    {
      "run_id": "baseline",
      "result_id": "21540ef668314df1425aadda80fe07a84a4ed510c7eaa2b7ec090f987dac7412",
      "item_id": "q1",
      "item_revision": 1,
      "item_revision_id": "3139ee5d6a53958434c4f726a486f1753958a04443fce0a032643273bafc12fb",
      "attempt": 1,
      "status": "FAILED",
      "input": {
        "q": "capital of France"
      },
      "updated_at": "2026-12-30T19:54:42.339710Z",
      "skip_reason": null,
      "trace_id": null,
      "span_id": null,
      "started_at": null,
      "finished_at": null,
      "error": {
        "type": "timeout"
      },
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.339710Z",
      "expected_output": "Paris"
    },
    {
      "run_id": "baseline",
      "result_id": "86197bcd82f4275ddaec205d9057fd8c104482634c9d989639bb3e8e8da6e3db",
      "item_id": "q5",
      "item_revision": 1,
      "item_revision_id": "ab4384573b9047bd881c4c663a2a0e0f40f2c51d3f43798d04675357d966dced",
      "attempt": 1,
      "status": "SKIPPED",
      "input": {
        "q": "color of sky"
      },
      "created_at": "2026-12-30T19:54:42.339710Z",
      "skip_reason": "no tool",
      "trace_id": null,
      "span_id": null,
      "started_at": null,
      "finished_at": null,
      "updated_at": "2026-12-30T19:54:42.339710Z",
      "revision": 1,
      "expected_output": "blue"
    },
    {
      "run_id": "baseline",
      "result_id": "9110be4252852a3cfd312213f8df8f0bb6a97a63a9b813e14d9f89f04b5fec1d",
      "item_id": "q2",
      "item_revision": 1,
      "item_revision_id": "e851f3ec8900078f0f54c26c074215742acd5def90c51a32dcacad7786544d12",
      "attempt": 1,
      "status": "SUCCEEDED",
      "input": {
        "q": "2+2"
      },
      "actual_output": "4",
      "skip_reason": null,
      "trace_id": null,
      "span_id": null,
      "started_at": null,
      "finished_at": null,
      "updated_at": "2026-12-30T19:54:42.339710Z",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.339710Z",
      "expected_output": "4"
    },
    {
      "run_id": "baseline",
      "result_id": "c176d6ecf210b09288e6ba801b28a6329b64bad0c34538d86f1a1460b4a00996",
      "item_id": "q3",
      "item_revision": 1,
      "item_revision_id": "9d86dcdbb5a83ba77c6b8da03d45c3ed262462a883fb2e165130ea2d853764fd",
      "attempt": 1,
      "status": "SUCCEEDED",
      "input": {
        "q": "largest planet"
      },
      "actual_output": "Saturn",
      "skip_reason": null,
      "trace_id": null,
      "span_id": null,
      "started_at": null,
      "finished_at": null,
      "updated_at": "2026-12-30T19:54:42.339710Z",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.339710Z",
      "expected_output": "Jupiter"
    }
  ],
  "next_cursor": null
};

export const candResults = {
  "rows": [
    {
      "run_id": "candidate",
      "result_id": "3c3280559e8988c58f77a690da1c26f13b94f2474a01a96b6c191609494b4881",
      "item_id": "q1",
      "item_revision": 1,
      "item_revision_id": "3139ee5d6a53958434c4f726a486f1753958a04443fce0a032643273bafc12fb",
      "attempt": 1,
      "status": "SUCCEEDED",
      "input": {
        "q": "capital of France"
      },
      "actual_output": "Paris",
      "skip_reason": null,
      "trace_id": "00000000000000000000000000000002",
      "span_id": null,
      "started_at": null,
      "finished_at": null,
      "updated_at": "2026-12-30T19:54:42.442491Z",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.442491Z",
      "expected_output": "Paris"
    },
    {
      "run_id": "candidate",
      "result_id": "5b7a6f9fb4d5ffdbf34e95b58e20c50113509973fe46c2c9ca3f3e84f93c1e5b",
      "item_id": "q3",
      "item_revision": 1,
      "item_revision_id": "9d86dcdbb5a83ba77c6b8da03d45c3ed262462a883fb2e165130ea2d853764fd",
      "attempt": 1,
      "status": "SUCCEEDED",
      "input": {
        "q": "largest planet"
      },
      "actual_output": "Jupiter",
      "skip_reason": null,
      "trace_id": "00000000000000000000000000000003",
      "span_id": null,
      "started_at": null,
      "finished_at": null,
      "updated_at": "2026-12-30T19:54:42.442491Z",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.442491Z",
      "expected_output": "Jupiter"
    },
    {
      "run_id": "candidate",
      "result_id": "5f5cce5a2d8b9232c55278ca5efa38dc32d3797ca8e89e1d746acaea37588230",
      "item_id": "q2",
      "item_revision": 1,
      "item_revision_id": "e851f3ec8900078f0f54c26c074215742acd5def90c51a32dcacad7786544d12",
      "attempt": 1,
      "status": "FAILED",
      "input": {
        "q": "2+2"
      },
      "updated_at": "2026-12-30T19:54:42.442491Z",
      "skip_reason": null,
      "trace_id": null,
      "span_id": null,
      "started_at": null,
      "finished_at": null,
      "error": {
        "type": "timeout"
      },
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.442491Z",
      "expected_output": "4"
    },
    {
      "run_id": "candidate",
      "result_id": "ef849097c60fcc6e7deb538ed94c7cab0722821b94172f0b162994abc08baa9c",
      "item_id": "q4",
      "item_revision": 1,
      "item_revision_id": "f4f08b59817609e28b306feadd53f1f6dea8029d44f8b8215a230641b39e9124",
      "attempt": 1,
      "status": "RUNNING",
      "input": {
        "q": "10/0"
      },
      "created_at": "2026-12-30T19:54:42.442491Z",
      "skip_reason": null,
      "trace_id": null,
      "span_id": null,
      "started_at": null,
      "finished_at": null,
      "updated_at": "2026-12-30T19:54:42.442491Z",
      "revision": 1
    }
  ],
  "next_cursor": null
};

export const q1Attempts = {
  "rows": [
    {
      "run_id": "baseline",
      "result_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
      "item_id": "q1",
      "item_revision": 1,
      "item_revision_id": "3139ee5d6a53958434c4f726a486f1753958a04443fce0a032643273bafc12fb",
      "attempt": 2,
      "status": "SUCCEEDED",
      "input": {
        "q": "capital of France"
      },
      "actual_output": "Paris",
      "skip_reason": null,
      "trace_id": "00000000000000000000000000000001",
      "span_id": "000000000000000c",
      "started_at": "2026-12-30T19:53:42.000000Z",
      "finished_at": "2026-12-30T19:53:44.000000Z",
      "updated_at": "2026-12-30T19:54:42.339710Z",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.339710Z",
      "expected_output": "Paris"
    },
    {
      "run_id": "baseline",
      "result_id": "21540ef668314df1425aadda80fe07a84a4ed510c7eaa2b7ec090f987dac7412",
      "item_id": "q1",
      "item_revision": 1,
      "item_revision_id": "3139ee5d6a53958434c4f726a486f1753958a04443fce0a032643273bafc12fb",
      "attempt": 1,
      "status": "FAILED",
      "input": {
        "q": "capital of France"
      },
      "updated_at": "2026-12-30T19:54:42.339710Z",
      "skip_reason": null,
      "trace_id": null,
      "span_id": null,
      "started_at": null,
      "finished_at": null,
      "error": {
        "type": "timeout"
      },
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.339710Z",
      "expected_output": "Paris"
    }
  ],
  "next_cursor": null
};

export const baseSummary = {
  "run_id": "baseline",
  "dataset_id": "qa",
  "dataset_version": 1,
  "status": "COMPLETED",
  "counts": {
    "members": 5,
    "succeeded": 3,
    "failed": 1,
    "skipped": 1,
    "running": 0,
    "missing": 0
  },
  "groups": [
    {
      "group_id": "WyJhY2N1cmFjeSIsIk5VTUVSSUMiLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
      "name": "accuracy",
      "value_type": "NUMERIC",
      "source": "EVALUATOR",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "policy": "exclude",
      "scored": 3,
      "missing": 2,
      "conflicting": 0,
      "mean": 0.7000000000000001,
      "median": 0.9
    },
    {
      "group_id": "WyJleGFjdCIsIkJPT0xFQU4iLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
      "name": "exact",
      "value_type": "BOOLEAN",
      "source": "EVALUATOR",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "policy": "exclude",
      "scored": 2,
      "missing": 3,
      "conflicting": 0,
      "true_rate": 0.5
    },
    {
      "group_id": "WyJ0b25lIiwiQ0FURUdPUklDQUwiLCJIVU1BTiIsImp1ZGdlIiwiMSJd",
      "name": "tone",
      "value_type": "CATEGORICAL",
      "source": "HUMAN",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "policy": "exclude",
      "scored": 0,
      "missing": 4,
      "conflicting": 1,
      "labels": []
    }
  ],
  "run_scores": [],
  "metrics": {
    "task_duration": {
      "source": "experiment_results: finished_at - started_at, ms",
      "n": 1,
      "mean": 2000.0,
      "median": 2000.0
    },
    "application_latency": {
      "source": "traces_latest: the result's span, else its trace's extent, ms",
      "n": 1,
      "mean": 1800.0,
      "median": 1800.0
    },
    "evaluator_duration": {
      "source": "traces_latest: extent of each score trace that is not the result's trace, ms",
      "n": 0,
      "mean": null,
      "median": null
    },
    "application_cost": {
      "source": "traces_latest: the results' traces, provided cost plus model prices",
      "n": 1,
      "total": 0.0048000000000000004,
      "estimated": true,
      "partial": false
    },
    "evaluator_cost": {
      "source": "traces_latest: the score traces, provided cost plus model prices",
      "n": 0,
      "total": null,
      "estimated": false,
      "partial": false
    }
  }
};

export const compare = {
  "dataset_id": "qa",
  "dataset_version": 1,
  "runs": [
    {
      "run_id": "baseline",
      "dataset_id": "qa",
      "dataset_version": 1,
      "status": "COMPLETED",
      "counts": {
        "members": 5,
        "succeeded": 3,
        "failed": 1,
        "skipped": 1,
        "running": 0,
        "missing": 0
      },
      "groups": [
        {
          "group_id": "WyJhY2N1cmFjeSIsIk5VTUVSSUMiLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "accuracy",
          "value_type": "NUMERIC",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 3,
          "missing": 2,
          "conflicting": 0,
          "mean": 0.7000000000000001,
          "median": 0.9
        },
        {
          "group_id": "WyJleGFjdCIsIkJPT0xFQU4iLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "exact",
          "value_type": "BOOLEAN",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 2,
          "missing": 3,
          "conflicting": 0,
          "true_rate": 0.5
        },
        {
          "group_id": "WyJ0b25lIiwiQ0FURUdPUklDQUwiLCJIVU1BTiIsImp1ZGdlIiwiMSJd",
          "name": "tone",
          "value_type": "CATEGORICAL",
          "source": "HUMAN",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 0,
          "missing": 4,
          "conflicting": 1,
          "labels": []
        }
      ],
      "run_scores": [],
      "metrics": {
        "task_duration": {
          "source": "experiment_results: finished_at - started_at, ms",
          "n": 1,
          "mean": 2000.0,
          "median": 2000.0
        },
        "application_latency": {
          "source": "traces_latest: the result's span, else its trace's extent, ms",
          "n": 1,
          "mean": 1800.0,
          "median": 1800.0
        },
        "evaluator_duration": {
          "source": "traces_latest: extent of each score trace that is not the result's trace, ms",
          "n": 0,
          "mean": null,
          "median": null
        },
        "application_cost": {
          "source": "traces_latest: the results' traces, provided cost plus model prices",
          "n": 1,
          "total": 0.0048000000000000004,
          "estimated": true,
          "partial": false
        },
        "evaluator_cost": {
          "source": "traces_latest: the score traces, provided cost plus model prices",
          "n": 0,
          "total": null,
          "estimated": false,
          "partial": false
        }
      },
      "role": "baseline"
    },
    {
      "run_id": "candidate",
      "dataset_id": "qa",
      "dataset_version": 1,
      "status": "RUNNING",
      "counts": {
        "members": 5,
        "succeeded": 2,
        "failed": 1,
        "skipped": 0,
        "running": 1,
        "missing": 1
      },
      "groups": [
        {
          "group_id": "WyJhY2N1cmFjeSIsIk5VTUVSSUMiLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "accuracy",
          "value_type": "NUMERIC",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 2,
          "missing": 3,
          "conflicting": 0,
          "mean": 0.8500000000000001,
          "median": 0.8500000000000001
        },
        {
          "group_id": "WyJleGFjdCIsIkJPT0xFQU4iLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "exact",
          "value_type": "BOOLEAN",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 2,
          "missing": 3,
          "conflicting": 0,
          "true_rate": 1.0
        },
        {
          "group_id": "WyJ0b25lIiwiQ0FURUdPUklDQUwiLCJIVU1BTiIsImp1ZGdlIiwiMSJd",
          "name": "tone",
          "value_type": "CATEGORICAL",
          "source": "HUMAN",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 1,
          "missing": 4,
          "conflicting": 0,
          "labels": [
            {
              "label": "formal",
              "count": 1,
              "proportion": 1.0
            }
          ]
        }
      ],
      "run_scores": [],
      "metrics": {
        "task_duration": {
          "source": "experiment_results: finished_at - started_at, ms",
          "n": 0,
          "mean": null,
          "median": null
        },
        "application_latency": {
          "source": "traces_latest: the result's span, else its trace's extent, ms",
          "n": 2,
          "mean": 2000.0,
          "median": 2000.0
        },
        "evaluator_duration": {
          "source": "traces_latest: extent of each score trace that is not the result's trace, ms",
          "n": 1,
          "mean": 500.0,
          "median": 500.0
        },
        "application_cost": {
          "source": "traces_latest: the results' traces, provided cost plus model prices",
          "n": 2,
          "total": 0.002937,
          "estimated": true,
          "partial": false
        },
        "evaluator_cost": {
          "source": "traces_latest: the score traces, provided cost plus model prices",
          "n": 1,
          "total": 0.0008500000000000001,
          "estimated": true,
          "partial": false
        }
      },
      "role": "candidate"
    }
  ],
  "paired": [
    {
      "candidate": "candidate",
      "groups": [
        {
          "group_id": "WyJhY2N1cmFjeSIsIk5VTUVSSUMiLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "accuracy",
          "value_type": "NUMERIC",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "n_paired": 2,
          "direction": null,
          "delta_mean": 0.25,
          "delta_median": 0.25,
          "improved": null,
          "regressed": null,
          "unchanged": null
        },
        {
          "group_id": "WyJleGFjdCIsIkJPT0xFQU4iLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "exact",
          "value_type": "BOOLEAN",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "n_paired": 2,
          "direction": null,
          "delta_mean": null,
          "delta_median": null,
          "improved": 1,
          "regressed": 0,
          "unchanged": 1
        },
        {
          "group_id": "WyJ0b25lIiwiQ0FURUdPUklDQUwiLCJIVU1BTiIsImp1ZGdlIiwiMSJd",
          "name": "tone",
          "value_type": "CATEGORICAL",
          "source": "HUMAN",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "n_paired": 0,
          "direction": null,
          "delta_mean": null,
          "delta_median": null,
          "improved": null,
          "regressed": null,
          "unchanged": 0,
          "changed": 0
        }
      ]
    }
  ]
};

export const compareHigher = {
  "dataset_id": "qa",
  "dataset_version": 1,
  "runs": [
    {
      "run_id": "baseline",
      "dataset_id": "qa",
      "dataset_version": 1,
      "status": "COMPLETED",
      "counts": {
        "members": 5,
        "succeeded": 3,
        "failed": 1,
        "skipped": 1,
        "running": 0,
        "missing": 0
      },
      "groups": [
        {
          "group_id": "WyJhY2N1cmFjeSIsIk5VTUVSSUMiLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "accuracy",
          "value_type": "NUMERIC",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 3,
          "missing": 2,
          "conflicting": 0,
          "mean": 0.7000000000000001,
          "median": 0.9
        },
        {
          "group_id": "WyJleGFjdCIsIkJPT0xFQU4iLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "exact",
          "value_type": "BOOLEAN",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 2,
          "missing": 3,
          "conflicting": 0,
          "true_rate": 0.5
        },
        {
          "group_id": "WyJ0b25lIiwiQ0FURUdPUklDQUwiLCJIVU1BTiIsImp1ZGdlIiwiMSJd",
          "name": "tone",
          "value_type": "CATEGORICAL",
          "source": "HUMAN",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 0,
          "missing": 4,
          "conflicting": 1,
          "labels": []
        }
      ],
      "run_scores": [],
      "metrics": {
        "task_duration": {
          "source": "experiment_results: finished_at - started_at, ms",
          "n": 1,
          "mean": 2000.0,
          "median": 2000.0
        },
        "application_latency": {
          "source": "traces_latest: the result's span, else its trace's extent, ms",
          "n": 1,
          "mean": 1800.0,
          "median": 1800.0
        },
        "evaluator_duration": {
          "source": "traces_latest: extent of each score trace that is not the result's trace, ms",
          "n": 0,
          "mean": null,
          "median": null
        },
        "application_cost": {
          "source": "traces_latest: the results' traces, provided cost plus model prices",
          "n": 1,
          "total": 0.0048000000000000004,
          "estimated": true,
          "partial": false
        },
        "evaluator_cost": {
          "source": "traces_latest: the score traces, provided cost plus model prices",
          "n": 0,
          "total": null,
          "estimated": false,
          "partial": false
        }
      },
      "role": "baseline"
    },
    {
      "run_id": "candidate",
      "dataset_id": "qa",
      "dataset_version": 1,
      "status": "RUNNING",
      "counts": {
        "members": 5,
        "succeeded": 2,
        "failed": 1,
        "skipped": 0,
        "running": 1,
        "missing": 1
      },
      "groups": [
        {
          "group_id": "WyJhY2N1cmFjeSIsIk5VTUVSSUMiLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "accuracy",
          "value_type": "NUMERIC",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 2,
          "missing": 3,
          "conflicting": 0,
          "mean": 0.8500000000000001,
          "median": 0.8500000000000001
        },
        {
          "group_id": "WyJleGFjdCIsIkJPT0xFQU4iLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "exact",
          "value_type": "BOOLEAN",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 2,
          "missing": 3,
          "conflicting": 0,
          "true_rate": 1.0
        },
        {
          "group_id": "WyJ0b25lIiwiQ0FURUdPUklDQUwiLCJIVU1BTiIsImp1ZGdlIiwiMSJd",
          "name": "tone",
          "value_type": "CATEGORICAL",
          "source": "HUMAN",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "scored": 1,
          "missing": 4,
          "conflicting": 0,
          "labels": [
            {
              "label": "formal",
              "count": 1,
              "proportion": 1.0
            }
          ]
        }
      ],
      "run_scores": [],
      "metrics": {
        "task_duration": {
          "source": "experiment_results: finished_at - started_at, ms",
          "n": 0,
          "mean": null,
          "median": null
        },
        "application_latency": {
          "source": "traces_latest: the result's span, else its trace's extent, ms",
          "n": 2,
          "mean": 2000.0,
          "median": 2000.0
        },
        "evaluator_duration": {
          "source": "traces_latest: extent of each score trace that is not the result's trace, ms",
          "n": 1,
          "mean": 500.0,
          "median": 500.0
        },
        "application_cost": {
          "source": "traces_latest: the results' traces, provided cost plus model prices",
          "n": 2,
          "total": 0.002937,
          "estimated": true,
          "partial": false
        },
        "evaluator_cost": {
          "source": "traces_latest: the score traces, provided cost plus model prices",
          "n": 1,
          "total": 0.0008500000000000001,
          "estimated": true,
          "partial": false
        }
      },
      "role": "candidate"
    }
  ],
  "paired": [
    {
      "candidate": "candidate",
      "groups": [
        {
          "group_id": "WyJhY2N1cmFjeSIsIk5VTUVSSUMiLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "accuracy",
          "value_type": "NUMERIC",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "n_paired": 2,
          "direction": "higher",
          "delta_mean": 0.25,
          "delta_median": 0.25,
          "improved": 1,
          "regressed": 1,
          "unchanged": 0
        },
        {
          "group_id": "WyJleGFjdCIsIkJPT0xFQU4iLCJFVkFMVUFUT1IiLCJqdWRnZSIsIjEiXQ",
          "name": "exact",
          "value_type": "BOOLEAN",
          "source": "EVALUATOR",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "n_paired": 2,
          "direction": null,
          "delta_mean": null,
          "delta_median": null,
          "improved": 1,
          "regressed": 0,
          "unchanged": 1
        },
        {
          "group_id": "WyJ0b25lIiwiQ0FURUdPUklDQUwiLCJIVU1BTiIsImp1ZGdlIiwiMSJd",
          "name": "tone",
          "value_type": "CATEGORICAL",
          "source": "HUMAN",
          "evaluator_name": "judge",
          "evaluator_version": "1",
          "policy": "exclude",
          "n_paired": 0,
          "direction": null,
          "delta_mean": null,
          "delta_median": null,
          "improved": null,
          "regressed": null,
          "unchanged": 0,
          "changed": 0
        }
      ]
    }
  ]
};

export const examples = {
  "rows": [
    {
      "item_id": "q1",
      "item_revision_id": "3139ee5d6a53958434c4f726a486f1753958a04443fce0a032643273bafc12fb",
      "runs": {
        "baseline": {
          "run_id": "baseline",
          "item_id": "q1",
          "result_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
          "attempt": 2,
          "status": "SUCCEEDED",
          "attempts": 2,
          "actual_output": "Paris",
          "skip_reason": null,
          "trace_id": "00000000000000000000000000000001",
          "span_id": "000000000000000c",
          "started_at": "2026-12-30T19:53:42.000000Z",
          "finished_at": "2026-12-30T19:53:44.000000Z",
          "scores": [
            {
              "score_id": "b1a",
              "name": "accuracy",
              "value_type": "NUMERIC",
              "numeric_value": 1.0,
              "boolean_value": null,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q1",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            },
            {
              "score_id": "b1e",
              "name": "exact",
              "value_type": "BOOLEAN",
              "numeric_value": null,
              "boolean_value": true,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q1",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            },
            {
              "score_id": "b1t",
              "name": "tone",
              "value_type": "CATEGORICAL",
              "numeric_value": null,
              "boolean_value": null,
              "categorical_value": "formal",
              "explanation": null,
              "item_id": "q1",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
              "trace_id": null,
              "source": "HUMAN",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            },
            {
              "score_id": "b1t2",
              "name": "tone",
              "value_type": "CATEGORICAL",
              "numeric_value": null,
              "boolean_value": null,
              "categorical_value": "casual",
              "explanation": null,
              "item_id": "q1",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
              "trace_id": null,
              "source": "HUMAN",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            }
          ]
        },
        "candidate": {
          "run_id": "candidate",
          "item_id": "q1",
          "result_id": "3c3280559e8988c58f77a690da1c26f13b94f2474a01a96b6c191609494b4881",
          "attempt": 1,
          "status": "SUCCEEDED",
          "attempts": 1,
          "actual_output": "Paris",
          "skip_reason": null,
          "trace_id": "00000000000000000000000000000002",
          "span_id": null,
          "started_at": null,
          "finished_at": null,
          "scores": [
            {
              "score_id": "c1a",
              "name": "accuracy",
              "value_type": "NUMERIC",
              "numeric_value": 0.8,
              "boolean_value": null,
              "categorical_value": null,
              "explanation": "close but verbose",
              "item_id": "q1",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "3c3280559e8988c58f77a690da1c26f13b94f2474a01a96b6c191609494b4881",
              "trace_id": "00000000000000000000000000000009",
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "candidate"
            },
            {
              "score_id": "c1e",
              "name": "exact",
              "value_type": "BOOLEAN",
              "numeric_value": null,
              "boolean_value": true,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q1",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "3c3280559e8988c58f77a690da1c26f13b94f2474a01a96b6c191609494b4881",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "candidate"
            },
            {
              "score_id": "c1t",
              "name": "tone",
              "value_type": "CATEGORICAL",
              "numeric_value": null,
              "boolean_value": null,
              "categorical_value": "formal",
              "explanation": null,
              "item_id": "q1",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "3c3280559e8988c58f77a690da1c26f13b94f2474a01a96b6c191609494b4881",
              "trace_id": null,
              "source": "HUMAN",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "candidate"
            }
          ]
        }
      }
    },
    {
      "item_id": "q2",
      "item_revision_id": "e851f3ec8900078f0f54c26c074215742acd5def90c51a32dcacad7786544d12",
      "runs": {
        "baseline": {
          "run_id": "baseline",
          "item_id": "q2",
          "result_id": "9110be4252852a3cfd312213f8df8f0bb6a97a63a9b813e14d9f89f04b5fec1d",
          "attempt": 1,
          "status": "SUCCEEDED",
          "attempts": 1,
          "actual_output": "4",
          "skip_reason": null,
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "finished_at": null,
          "scores": [
            {
              "score_id": "b2a",
              "name": "accuracy",
              "value_type": "NUMERIC",
              "numeric_value": 0.9,
              "boolean_value": null,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q2",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "9110be4252852a3cfd312213f8df8f0bb6a97a63a9b813e14d9f89f04b5fec1d",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            }
          ]
        },
        "candidate": {
          "run_id": "candidate",
          "item_id": "q2",
          "result_id": "5f5cce5a2d8b9232c55278ca5efa38dc32d3797ca8e89e1d746acaea37588230",
          "attempt": 1,
          "status": "FAILED",
          "error": {
            "type": "timeout"
          },
          "attempts": 1,
          "skip_reason": null,
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "finished_at": null,
          "scores": []
        }
      }
    },
    {
      "item_id": "q3",
      "item_revision_id": "9d86dcdbb5a83ba77c6b8da03d45c3ed262462a883fb2e165130ea2d853764fd",
      "runs": {
        "baseline": {
          "run_id": "baseline",
          "item_id": "q3",
          "result_id": "c176d6ecf210b09288e6ba801b28a6329b64bad0c34538d86f1a1460b4a00996",
          "attempt": 1,
          "status": "SUCCEEDED",
          "attempts": 1,
          "actual_output": "Saturn",
          "skip_reason": null,
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "finished_at": null,
          "scores": [
            {
              "score_id": "b3a",
              "name": "accuracy",
              "value_type": "NUMERIC",
              "numeric_value": 0.2,
              "boolean_value": null,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q3",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "c176d6ecf210b09288e6ba801b28a6329b64bad0c34538d86f1a1460b4a00996",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            },
            {
              "score_id": "b3e",
              "name": "exact",
              "value_type": "BOOLEAN",
              "numeric_value": null,
              "boolean_value": false,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q3",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "c176d6ecf210b09288e6ba801b28a6329b64bad0c34538d86f1a1460b4a00996",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            }
          ]
        },
        "candidate": {
          "run_id": "candidate",
          "item_id": "q3",
          "result_id": "5b7a6f9fb4d5ffdbf34e95b58e20c50113509973fe46c2c9ca3f3e84f93c1e5b",
          "attempt": 1,
          "status": "SUCCEEDED",
          "attempts": 1,
          "actual_output": "Jupiter",
          "skip_reason": null,
          "trace_id": "00000000000000000000000000000003",
          "span_id": null,
          "started_at": null,
          "finished_at": null,
          "scores": [
            {
              "score_id": "c3a",
              "name": "accuracy",
              "value_type": "NUMERIC",
              "numeric_value": 0.9,
              "boolean_value": null,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q3",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "5b7a6f9fb4d5ffdbf34e95b58e20c50113509973fe46c2c9ca3f3e84f93c1e5b",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "candidate"
            },
            {
              "score_id": "c3e",
              "name": "exact",
              "value_type": "BOOLEAN",
              "numeric_value": null,
              "boolean_value": true,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q3",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "5b7a6f9fb4d5ffdbf34e95b58e20c50113509973fe46c2c9ca3f3e84f93c1e5b",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "candidate"
            }
          ]
        }
      }
    },
    {
      "item_id": "q4",
      "item_revision_id": "f4f08b59817609e28b306feadd53f1f6dea8029d44f8b8215a230641b39e9124",
      "runs": {
        "baseline": {
          "run_id": "baseline",
          "item_id": "q4",
          "result_id": "176ee7b25060b78880f90ce41d04e18eeef35c80499e7f77caa59788b8e2ebb9",
          "attempt": 1,
          "status": "FAILED",
          "error": {
            "type": "ZeroDivisionError"
          },
          "attempts": 1,
          "skip_reason": null,
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "finished_at": null,
          "scores": []
        },
        "candidate": {
          "run_id": "candidate",
          "item_id": "q4",
          "result_id": "ef849097c60fcc6e7deb538ed94c7cab0722821b94172f0b162994abc08baa9c",
          "attempt": 1,
          "status": "RUNNING",
          "finished_at": null,
          "attempts": 1,
          "skip_reason": null,
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "scores": []
        }
      }
    },
    {
      "item_id": "q5",
      "item_revision_id": "ab4384573b9047bd881c4c663a2a0e0f40f2c51d3f43798d04675357d966dced",
      "runs": {
        "baseline": {
          "run_id": "baseline",
          "item_id": "q5",
          "result_id": "86197bcd82f4275ddaec205d9057fd8c104482634c9d989639bb3e8e8da6e3db",
          "attempt": 1,
          "status": "SKIPPED",
          "finished_at": null,
          "attempts": 1,
          "skip_reason": "no tool",
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "scores": []
        },
        "candidate": {
          "status": "MISSING",
          "scores": []
        }
      }
    }
  ],
  "next_cursor": null
};

export const examplesS2F = {
  "rows": [
    {
      "item_id": "q2",
      "item_revision_id": "e851f3ec8900078f0f54c26c074215742acd5def90c51a32dcacad7786544d12",
      "runs": {
        "baseline": {
          "run_id": "baseline",
          "item_id": "q2",
          "result_id": "9110be4252852a3cfd312213f8df8f0bb6a97a63a9b813e14d9f89f04b5fec1d",
          "attempt": 1,
          "status": "SUCCEEDED",
          "attempts": 1,
          "actual_output": "4",
          "skip_reason": null,
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "finished_at": null,
          "scores": [
            {
              "score_id": "b2a",
              "name": "accuracy",
              "value_type": "NUMERIC",
              "numeric_value": 0.9,
              "boolean_value": null,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q2",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "9110be4252852a3cfd312213f8df8f0bb6a97a63a9b813e14d9f89f04b5fec1d",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            }
          ]
        },
        "candidate": {
          "run_id": "candidate",
          "item_id": "q2",
          "result_id": "5f5cce5a2d8b9232c55278ca5efa38dc32d3797ca8e89e1d746acaea37588230",
          "attempt": 1,
          "status": "FAILED",
          "error": {
            "type": "timeout"
          },
          "attempts": 1,
          "skip_reason": null,
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "finished_at": null,
          "scores": []
        }
      }
    }
  ],
  "next_cursor": null
};

export const baseExamples = {
  "rows": [
    {
      "item_id": "q1",
      "item_revision_id": "3139ee5d6a53958434c4f726a486f1753958a04443fce0a032643273bafc12fb",
      "runs": {
        "baseline": {
          "run_id": "baseline",
          "item_id": "q1",
          "result_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
          "attempt": 2,
          "status": "SUCCEEDED",
          "attempts": 2,
          "actual_output": "Paris",
          "skip_reason": null,
          "trace_id": "00000000000000000000000000000001",
          "span_id": "000000000000000c",
          "started_at": "2026-12-30T19:53:42.000000Z",
          "finished_at": "2026-12-30T19:53:44.000000Z",
          "scores": [
            {
              "score_id": "b1a",
              "name": "accuracy",
              "value_type": "NUMERIC",
              "numeric_value": 1.0,
              "boolean_value": null,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q1",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            },
            {
              "score_id": "b1e",
              "name": "exact",
              "value_type": "BOOLEAN",
              "numeric_value": null,
              "boolean_value": true,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q1",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            },
            {
              "score_id": "b1t",
              "name": "tone",
              "value_type": "CATEGORICAL",
              "numeric_value": null,
              "boolean_value": null,
              "categorical_value": "formal",
              "explanation": null,
              "item_id": "q1",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
              "trace_id": null,
              "source": "HUMAN",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            },
            {
              "score_id": "b1t2",
              "name": "tone",
              "value_type": "CATEGORICAL",
              "numeric_value": null,
              "boolean_value": null,
              "categorical_value": "casual",
              "explanation": null,
              "item_id": "q1",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
              "trace_id": null,
              "source": "HUMAN",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            }
          ]
        }
      }
    },
    {
      "item_id": "q2",
      "item_revision_id": "e851f3ec8900078f0f54c26c074215742acd5def90c51a32dcacad7786544d12",
      "runs": {
        "baseline": {
          "run_id": "baseline",
          "item_id": "q2",
          "result_id": "9110be4252852a3cfd312213f8df8f0bb6a97a63a9b813e14d9f89f04b5fec1d",
          "attempt": 1,
          "status": "SUCCEEDED",
          "attempts": 1,
          "actual_output": "4",
          "skip_reason": null,
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "finished_at": null,
          "scores": [
            {
              "score_id": "b2a",
              "name": "accuracy",
              "value_type": "NUMERIC",
              "numeric_value": 0.9,
              "boolean_value": null,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q2",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "9110be4252852a3cfd312213f8df8f0bb6a97a63a9b813e14d9f89f04b5fec1d",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            }
          ]
        }
      }
    },
    {
      "item_id": "q3",
      "item_revision_id": "9d86dcdbb5a83ba77c6b8da03d45c3ed262462a883fb2e165130ea2d853764fd",
      "runs": {
        "baseline": {
          "run_id": "baseline",
          "item_id": "q3",
          "result_id": "c176d6ecf210b09288e6ba801b28a6329b64bad0c34538d86f1a1460b4a00996",
          "attempt": 1,
          "status": "SUCCEEDED",
          "attempts": 1,
          "actual_output": "Saturn",
          "skip_reason": null,
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "finished_at": null,
          "scores": [
            {
              "score_id": "b3a",
              "name": "accuracy",
              "value_type": "NUMERIC",
              "numeric_value": 0.2,
              "boolean_value": null,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q3",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "c176d6ecf210b09288e6ba801b28a6329b64bad0c34538d86f1a1460b4a00996",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            },
            {
              "score_id": "b3e",
              "name": "exact",
              "value_type": "BOOLEAN",
              "numeric_value": null,
              "boolean_value": false,
              "categorical_value": null,
              "explanation": null,
              "item_id": "q3",
              "subject_type": "EXPERIMENT_RESULT",
              "subject_id": "c176d6ecf210b09288e6ba801b28a6329b64bad0c34538d86f1a1460b4a00996",
              "trace_id": null,
              "source": "EVALUATOR",
              "evaluator_name": "judge",
              "evaluator_version": "1",
              "revision": 1,
              "created_at": "2026-12-30T19:54:42.758199Z",
              "updated_at": "2026-12-30T19:54:42.758199Z",
              "run_id": "baseline"
            }
          ]
        }
      }
    },
    {
      "item_id": "q4",
      "item_revision_id": "f4f08b59817609e28b306feadd53f1f6dea8029d44f8b8215a230641b39e9124",
      "runs": {
        "baseline": {
          "run_id": "baseline",
          "item_id": "q4",
          "result_id": "176ee7b25060b78880f90ce41d04e18eeef35c80499e7f77caa59788b8e2ebb9",
          "attempt": 1,
          "status": "FAILED",
          "error": {
            "type": "ZeroDivisionError"
          },
          "attempts": 1,
          "skip_reason": null,
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "finished_at": null,
          "scores": []
        }
      }
    },
    {
      "item_id": "q5",
      "item_revision_id": "ab4384573b9047bd881c4c663a2a0e0f40f2c51d3f43798d04675357d966dced",
      "runs": {
        "baseline": {
          "run_id": "baseline",
          "item_id": "q5",
          "result_id": "86197bcd82f4275ddaec205d9057fd8c104482634c9d989639bb3e8e8da6e3db",
          "attempt": 1,
          "status": "SKIPPED",
          "finished_at": null,
          "attempts": 1,
          "skip_reason": "no tool",
          "trace_id": null,
          "span_id": null,
          "started_at": null,
          "scores": []
        }
      }
    }
  ],
  "next_cursor": null
};

export const incompatible = {
  "error": "runs compare only on the same dataset version",
  "runs": [
    {
      "run_id": "baseline",
      "dataset_id": "qa",
      "dataset_version": 1
    },
    {
      "run_id": "other",
      "dataset_id": "qa",
      "dataset_version": 2
    }
  ]
};

export const scores = {
  "rows": [
    {
      "score_id": "b1a",
      "name": "accuracy",
      "value_type": "NUMERIC",
      "numeric_value": 1.0,
      "boolean_value": null,
      "categorical_value": null,
      "explanation": null,
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
      "trace_id": null,
      "source": "EVALUATOR",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    },
    {
      "score_id": "b1e",
      "name": "exact",
      "value_type": "BOOLEAN",
      "numeric_value": null,
      "boolean_value": true,
      "categorical_value": null,
      "explanation": null,
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
      "trace_id": null,
      "source": "EVALUATOR",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    },
    {
      "score_id": "b1t",
      "name": "tone",
      "value_type": "CATEGORICAL",
      "numeric_value": null,
      "boolean_value": null,
      "categorical_value": "formal",
      "explanation": null,
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
      "trace_id": null,
      "source": "HUMAN",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    },
    {
      "score_id": "b1t2",
      "name": "tone",
      "value_type": "CATEGORICAL",
      "numeric_value": null,
      "boolean_value": null,
      "categorical_value": "casual",
      "explanation": null,
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "0043d8684fba79b6051312d127673a7c2f82bf644130726366ce126102592cf3",
      "trace_id": null,
      "source": "HUMAN",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    },
    {
      "score_id": "b2a",
      "name": "accuracy",
      "value_type": "NUMERIC",
      "numeric_value": 0.9,
      "boolean_value": null,
      "categorical_value": null,
      "explanation": null,
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "9110be4252852a3cfd312213f8df8f0bb6a97a63a9b813e14d9f89f04b5fec1d",
      "trace_id": null,
      "source": "EVALUATOR",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    },
    {
      "score_id": "b3a",
      "name": "accuracy",
      "value_type": "NUMERIC",
      "numeric_value": 0.2,
      "boolean_value": null,
      "categorical_value": null,
      "explanation": null,
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "c176d6ecf210b09288e6ba801b28a6329b64bad0c34538d86f1a1460b4a00996",
      "trace_id": null,
      "source": "EVALUATOR",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    },
    {
      "score_id": "b3e",
      "name": "exact",
      "value_type": "BOOLEAN",
      "numeric_value": null,
      "boolean_value": false,
      "categorical_value": null,
      "explanation": null,
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "c176d6ecf210b09288e6ba801b28a6329b64bad0c34538d86f1a1460b4a00996",
      "trace_id": null,
      "source": "EVALUATOR",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    },
    {
      "score_id": "c1a",
      "name": "accuracy",
      "value_type": "NUMERIC",
      "numeric_value": 0.8,
      "boolean_value": null,
      "categorical_value": null,
      "explanation": "close but verbose",
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "3c3280559e8988c58f77a690da1c26f13b94f2474a01a96b6c191609494b4881",
      "trace_id": "00000000000000000000000000000009",
      "source": "EVALUATOR",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    },
    {
      "score_id": "c1e",
      "name": "exact",
      "value_type": "BOOLEAN",
      "numeric_value": null,
      "boolean_value": true,
      "categorical_value": null,
      "explanation": null,
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "3c3280559e8988c58f77a690da1c26f13b94f2474a01a96b6c191609494b4881",
      "trace_id": null,
      "source": "EVALUATOR",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    },
    {
      "score_id": "c1t",
      "name": "tone",
      "value_type": "CATEGORICAL",
      "numeric_value": null,
      "boolean_value": null,
      "categorical_value": "formal",
      "explanation": null,
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "3c3280559e8988c58f77a690da1c26f13b94f2474a01a96b6c191609494b4881",
      "trace_id": null,
      "source": "HUMAN",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    },
    {
      "score_id": "c3a",
      "name": "accuracy",
      "value_type": "NUMERIC",
      "numeric_value": 0.9,
      "boolean_value": null,
      "categorical_value": null,
      "explanation": null,
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "5b7a6f9fb4d5ffdbf34e95b58e20c50113509973fe46c2c9ca3f3e84f93c1e5b",
      "trace_id": null,
      "source": "EVALUATOR",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    },
    {
      "score_id": "c3e",
      "name": "exact",
      "value_type": "BOOLEAN",
      "numeric_value": null,
      "boolean_value": true,
      "categorical_value": null,
      "explanation": null,
      "updated_at": "2026-12-30T19:54:42.758199Z",
      "subject_type": "EXPERIMENT_RESULT",
      "subject_id": "5b7a6f9fb4d5ffdbf34e95b58e20c50113509973fe46c2c9ca3f3e84f93c1e5b",
      "trace_id": null,
      "source": "EVALUATOR",
      "evaluator_name": "judge",
      "evaluator_version": "1",
      "revision": 1,
      "created_at": "2026-12-30T19:54:42.758199Z"
    }
  ],
  "next_cursor": null
};
