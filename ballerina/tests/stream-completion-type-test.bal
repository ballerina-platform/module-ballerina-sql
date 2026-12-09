// Copyright (c) 2026 WSO2 LLC. (http://www.wso2.com).
//
// WSO2 LLC. licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/test;

string streamCompletionDb = urlPrefix + "9014/StreamCompletion";

type CompletionBook record {|
    int id;
    string title;
|};

@test:BeforeGroups {
    value: ["stream-completion-type"]
}
function initStreamCompletionContainer() returns error? {
    check initializeDockerContainer("sql-stream-completion", "StreamCompletion", "9014", "streamcompletion",
            "stream-completion-test-data.sql");
    MockClient dbClient = check getMockClient(streamCompletionDb);
    _ = check dbClient->execute(`CREATE PROCEDURE CompletionBooksProc() READS SQL DATA DYNAMIC RESULT SETS 1
        BEGIN ATOMIC
            DECLARE r1 CURSOR WITH RETURN FOR SELECT id, title FROM CompletionBooks;
            OPEN r1;
        END`);
    _ = check dbClient->execute(`CREATE FUNCTION CompletionBooksFunc() RETURNS TABLE(id INT, title VARCHAR(20))
        READS SQL DATA RETURN TABLE(SELECT id, title FROM CompletionBooks)`);
    check dbClient.close();
}

@test:AfterGroups {
    value: ["stream-completion-type"]
}
function cleanStreamCompletionContainer() returns error? {
    check cleanDockerContainer("sql-stream-completion");
}

@test:Config {
    groups: ["stream-completion-type"]
}
function testQueryStreamCompletionType() returns error? {
    MockClient dbClient = check getMockClient(streamCompletionDb);
    stream<CompletionBook, Error?> result = dbClient->query(`SELECT id, title FROM CompletionBooks`);
    test:assertFalse(result is stream<CompletionBook>);
    test:assertTrue(result is stream<CompletionBook, Error?>);
    CompletionBook[] books = check from CompletionBook book in result select book;
    test:assertEquals(books, [{id: 1, title: "a"}]);
    check dbClient.close();
}

@test:Config {
    groups: ["stream-completion-type"]
}
function testErrorStreamCompletionType() returns error? {
    MockClient dbClient = check getMockClient(streamCompletionDb);
    stream<CompletionBook, Error?> result = dbClient->query(`SELECT id, title AS name FROM CompletionBooks`);
    test:assertFalse(result is stream<CompletionBook>);
    CompletionBook[]|string|error books = trap readAsStream(result);
    test:assertEquals(books, "not narrowed");
    CompletionBook[]|Error rows = from CompletionBook book in result select book;
    test:assertTrue(rows is Error);
    check dbClient.close();
}

@test:Config {
    groups: ["stream-completion-type"]
}
function testClosedClientStreamCompletionType() returns error? {
    MockClient dbClient = check getMockClient(streamCompletionDb);
    check dbClient.close();
    stream<CompletionBook, Error?> result = dbClient->query(`SELECT id, title FROM CompletionBooks`);
    test:assertFalse(result is stream<CompletionBook>);
    record {|CompletionBook value;|}|Error? next = result.next();
    test:assertTrue(next is Error);
}

@test:Config {
    groups: ["stream-completion-type"]
}
function testCallResultStreamCompletionType() returns error? {
    MockClient dbClient = check getMockClient(streamCompletionDb);
    ProcedureCallResult result = check dbClient->call(`{call CompletionBooksFunc()}`, [CompletionBook]);
    stream<record {}, Error?>? queryResult = result.queryResult;
    test:assertTrue(queryResult is stream<record {}, Error?>);
    test:assertFalse(queryResult is stream<record {}>);
    check result.close();
    check dbClient.close();
}

@test:Config {
    groups: ["stream-completion-type"]
}
function testNextCallResultStreamCompletionType() returns error? {
    MockClient dbClient = check getMockClient(streamCompletionDb);
    ProcedureCallResult result = check dbClient->call(`{call CompletionBooksProc()}`, [CompletionBook]);
    test:assertTrue(check result.getNextQueryResult());
    stream<record {}, Error?>? queryResult = result.queryResult;
    test:assertTrue(queryResult is stream<record {}, Error?>);
    test:assertFalse(queryResult is stream<record {}>);
    check result.close();
    check dbClient.close();
}

function readAsStream(any value) returns CompletionBook[]|string {
    if value is stream<CompletionBook> {
        return from CompletionBook book in value select book;
    }
    return "not narrowed";
}
