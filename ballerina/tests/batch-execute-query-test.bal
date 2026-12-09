// Copyright (c) 2020 WSO2 Inc. (http://www.wso2.org) All Rights Reserved.
//
// WSO2 Inc. licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/test;

string batchExecuteDB = urlPrefix + "9005/BatchExecute";

@test:BeforeGroups {
    value: ["batch-execute"]
}
function initBatchExecuteContainer() returns error? {
    check initializeDockerContainer("sql-batch-execute", "BatchExecute", "9005", "batchexecute", "batch-execute-test-data.sql");
}

@test:AfterGroups {
    value: ["batch-execute"]
}
function cleanBatchExecuteContainer() returns error? {
    check cleanDockerContainer("sql-batch-execute");
}

@test:Config {
    groups: ["batch-execute"]
}
function batchInsertIntoDataTable() returns error? {
    var data = [
        {intVal: 3, longVal: 9223372036854774807, floatVal: 123.34},
        {intVal: 4, longVal: 9223372036854774807, floatVal: 123.34},
        {intVal: 5, longVal: 9223372036854774807, floatVal: 123.34}
    ];
    ParameterizedQuery[] sqlQueries =
        from var row in data
        select `INSERT INTO DataTable (int_type, long_type, float_type) VALUES (${row.intVal}, ${row.longVal}, ${row.floatVal})`;
    validateBatchExecutionResult(check batchExecuteQueryMockClient(sqlQueries), [1, 1, 1], [2,3,4]);
}

@test:Config {
    groups: ["batch-execute"],
    dependsOn: [batchInsertIntoDataTable]
}
function batchInsertIntoDataTable2() returns error? {
    int intType = 6;
    ParameterizedQuery sqlQuery = `INSERT INTO DataTable (int_type) VALUES(${intType})`;
    ParameterizedQuery[] sqlQueries = [sqlQuery];
    validateBatchExecutionResult(check batchExecuteQueryMockClient(sqlQueries), [1], [5]);
}

@test:Config {
    groups: ["batch-execute"],
    dependsOn: [batchInsertIntoDataTable2]
}
function batchInsertIntoDataTableFailure() {
    var data = [
        {intVal: 7, longVal: 9223372036854774807, floatVal: 123.34},
        {intVal: 1, longVal: 9223372036854774807, floatVal: 123.34},
        {intVal: 9, longVal: 9223372036854774807, floatVal: 123.34}
    ];
    ParameterizedQuery[] sqlQueries =
        from var row in data
        select `INSERT INTO DataTable (int_type, long_type, float_type) VALUES (${row.intVal}, ${row.longVal}, ${row.floatVal})`;
    ExecutionResult[]|error result = batchExecuteQueryMockClient(sqlQueries);
    test:assertTrue(result is error);

    if result is BatchExecuteError {
        BatchExecuteErrorDetail errorDetails = result.detail();
        test:assertEquals(errorDetails.executionResults.length(), 1);
        test:assertEquals(errorDetails.executionResults[0].affectedRowCount, 1);
    } else {
        test:assertFail("BatchExecuteError expected.");
    }
}

@test:Config {
    groups: ["batch-execute"],
    dependsOn: [batchInsertIntoDataTable2]
}
function batchInsertIntoDataTableFailure3() {
    ParameterizedQuery[] sqlQueries = [
        `INSERT INTO DataTable (int_type, long_type, float_type) VALUES (13, 9223372036854774807, 123.34);`,
        `UPDATE DataTable1 SET int_type=13 WHERE int_type=13;`
    ];
    ExecutionResult[]|error result = batchExecuteQueryMockClient(sqlQueries);
    test:assertTrue(result is ApplicationError);
}

@test:Config {
    groups: ["batch-execute"]
}
function batchExecuteEmptyArray() returns error? {
    ExecutionResult[]|error result = batchExecuteQueryMockClient([]);
    test:assertTrue(result is ApplicationError, "ApplicationError expected.");

    MockClient dbClient = check new (url = batchExecuteDB, user = user, password = password);
    ExecutionResult[]|Error nativeResult = nativeBatchExecute(dbClient, []);
    check dbClient.close();
    if nativeResult is ApplicationError {
        test:assertTrue(nativeResult.message().includes("empty"), nativeResult.message());
    } else {
        test:assertFail("ApplicationError expected.");
    }
}

@test:Config {
    groups: ["batch-execute"]
}
function batchInsertExactMultipleOfChunkSize() returns error? {
    ParameterizedQuery[] sqlQueries = from int i in 0 ..< 2000
        select `INSERT INTO ChunkTable (int_type) VALUES (${i})`;
    ExecutionResult[] results = check batchExecuteQueryMockClient(sqlQueries);
    test:assertEquals(results.length(), 2000);
    foreach ExecutionResult result in results {
        test:assertEquals(result.affectedRowCount, 1);
        test:assertTrue(result.lastInsertId is int, "Last insert id expected.");
    }
}

@test:Config {
    groups: ["batch-execute"]
}
function batchInsertWithKeyCountMismatch() returns error? {
    ParameterizedQuery[] sqlQueries = from int grp in [0, 1]
        select `INSERT INTO KeyTable (int_type) SELECT int_type FROM KeySourceTable WHERE grp = ${grp}`;
    ExecutionResult[] results = check batchExecuteQueryMockClient(sqlQueries);
    test:assertEquals(results.length(), 2);
    test:assertEquals(results[0].affectedRowCount, 0);
    test:assertEquals(results[1].affectedRowCount, 1);
    foreach ExecutionResult result in results {
        test:assertEquals(result.lastInsertId, ());
    }
}

isolated function validateBatchExecutionResult(ExecutionResult[] results, int[] rowCount, int[] lastId) {
    test:assertEquals(results.length(), rowCount.length());

    int i = 0;
    while (i < results.length()) {
        test:assertEquals(results[i].affectedRowCount, rowCount[i]);
        int|string? lastInsertIdVal = results[i].lastInsertId;
        if lastId[i] == -1 {
            test:assertEquals(lastInsertIdVal, ());
        } else if lastInsertIdVal is int {
            test:assertTrue(lastInsertIdVal > 1, "Last Insert Id is nil.");
        } else {
            test:assertFail("The last insert id should be an integer.");
        }
        i = i + 1;
    }
}

function batchExecuteQueryMockClient(ParameterizedQuery[] sqlQueries)
returns ExecutionResult[]|error {
    MockClient dbClient = check new (url = batchExecuteDB, user = user, password = password);
    ExecutionResult[] result = check dbClient->batchExecute(sqlQueries);
    check dbClient.close();
    return result;
}
