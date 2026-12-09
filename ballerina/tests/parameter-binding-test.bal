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

import ballerina/lang.'string as strings;
import ballerina/test;
import ballerina/time;

string parameterBindingDb = urlPrefix + "9016/ParameterBinding";

// 2021-02-03T10:20:30Z
const int BINDING_EPOCH_SECONDS = 1612347630;

@test:BeforeGroups {
    value: ["parameter-binding"]
}
function initParameterBindingContainer() returns error? {
    check initializeDockerContainer("sql-parameter-binding", "ParameterBinding", "9016", "binding",
            "parameter-binding-test-data.sql");
    MockClient dbClient = check getMockClient(parameterBindingDb);
    _ = check dbClient->execute(`CREATE PROCEDURE BindingFloatOut(OUT p_float FLOAT)
        BEGIN ATOMIC
            SET p_float = 1.1;
        END`);
    _ = check dbClient->execute(`CREATE PROCEDURE BindingTimeOut(OUT p_timestamp TIMESTAMP, OUT p_date DATE,
            OUT p_time TIME)
        READS SQL DATA
        BEGIN ATOMIC
            SELECT timestamp_type, date_type, time_type INTO p_timestamp, p_date, p_time
                FROM BindingTypes WHERE row_id = 1;
        END`);
    check dbClient.close();
}

@test:AfterGroups {
    value: ["parameter-binding"]
}
function cleanParameterBindingContainer() returns error? {
    check cleanDockerContainer("sql-parameter-binding");
}

function bindAndReadString(ParameterizedQuery insert, ParameterizedQuery read) returns string|error {
    MockClient dbClient = check getMockClient(parameterBindingDb);
    do {
        _ = check dbClient->execute(insert);
        string value = check dbClient->queryRow(read);
        check dbClient.close();
        return value;
    } on fail error e {
        check dbClient.close();
        return e;
    }
}

@test:Config {
    groups: ["parameter-binding"]
}
function testFloatValueBindsDoublePrecision() returns error? {
    FloatValue value = new (1.1);
    MockClient dbClient = check getMockClient(parameterBindingDb);
    _ = check dbClient->execute(`INSERT INTO BindingTypes (row_id, float_type) VALUES (10, ${value})`);
    float result = check dbClient->queryRow(`SELECT float_type FROM BindingTypes WHERE row_id = 10`);
    check dbClient.close();
    test:assertEquals(result, 1.1);
}

@test:Config {
    groups: ["parameter-binding"]
}
function testFloatOutParameterReadsDoublePrecision() returns error? {
    FloatOutParameter value = new;
    MockClient dbClient = check getMockClient(parameterBindingDb);
    ProcedureCallResult result = check dbClient->call(`CALL BindingFloatOut(${value})`);
    float|Error floatValue = value.get(float);
    check result.close();
    check dbClient.close();
    test:assertEquals(floatValue, 1.1);
}

@test:Config {
    groups: ["parameter-binding"]
}
function testUtcRoundTripThroughTimestamp() returns error? {
    time:Utc value = check time:utcFromString("2021-02-03T10:20:30.25Z");
    MockClient dbClient = check getMockClient(parameterBindingDb);
    _ = check dbClient->execute(`INSERT INTO BindingTypes (row_id, timestamp_type) VALUES (20, ${value})`);
    time:Utc result = check dbClient->queryRow(`SELECT timestamp_type FROM BindingTypes WHERE row_id = 20`);
    string stored = check dbClient->queryRow(
            `SELECT CAST(timestamp_type AS VARCHAR(30)) FROM BindingTypes WHERE row_id = 20`);
    check dbClient.close();
    test:assertEquals(result, value);
    test:assertTrue(strings:startsWith(stored, "2021-02-03 10:20:30.25"), stored);
}

@test:Config {
    groups: ["parameter-binding"]
}
function testTimeColumnsToIntInUtc() returns error? {
    MockClient dbClient = check getMockClient(parameterBindingDb);
    int timestampMillis = check dbClient->queryRow(`SELECT timestamp_type FROM BindingTypes WHERE row_id = 1`);
    int dateMillis = check dbClient->queryRow(`SELECT date_type FROM BindingTypes WHERE row_id = 1`);
    int timeMillis = check dbClient->queryRow(`SELECT time_type FROM BindingTypes WHERE row_id = 1`);
    time:Utc timestampUtc = check dbClient->queryRow(`SELECT timestamp_type FROM BindingTypes WHERE row_id = 1`);
    check dbClient.close();
    test:assertEquals(timestampMillis, BINDING_EPOCH_SECONDS * 1000);
    test:assertEquals(dateMillis, 86400000);
    test:assertEquals(timeMillis, 3600000);
    test:assertEquals(timestampUtc, <time:Utc>[BINDING_EPOCH_SECONDS, 0]);
}

@test:Config {
    groups: ["parameter-binding"]
}
function testTimeOutParametersInUtc() returns error? {
    TimestampOutParameter timestampOut = new;
    DateOutParameter dateOut = new;
    TimeOutParameter timeOut = new;
    MockClient dbClient = check getMockClient(parameterBindingDb);
    ProcedureCallResult result = check dbClient->call(`CALL BindingTimeOut(${timestampOut}, ${dateOut}, ${timeOut})`);
    time:Utc|Error timestampUtc = timestampOut.get(time:Utc);
    int|Error timestampMillis = timestampOut.get(int);
    int|Error dateMillis = dateOut.get(int);
    int|Error timeMillis = timeOut.get(int);
    check result.close();
    check dbClient.close();
    test:assertEquals(timestampUtc, <time:Utc>[BINDING_EPOCH_SECONDS, 0]);
    test:assertEquals(timestampMillis, BINDING_EPOCH_SECONDS * 1000);
    test:assertEquals(dateMillis, 86400000);
    test:assertEquals(timeMillis, 3600000);
}

@test:Config {
    groups: ["parameter-binding"]
}
function testUtcTimestampArrayElementsInUtc() returns error? {
    time:Utc value = [BINDING_EPOCH_SECONDS, 0];
    TimestampArrayValue array = new ([value]);
    string stored = check bindAndReadString(
            `INSERT INTO BindingTypes (row_id, timestamp_array) VALUES (30, ${array})`,
            `SELECT CAST(timestamp_array[1] AS VARCHAR(30)) FROM BindingTypes WHERE row_id = 30`);
    test:assertTrue(strings:startsWith(stored, "2021-02-03 10:20:30"), stored);
}

@test:Config {
    groups: ["parameter-binding"]
}
function testUtcTupleLiteralParameter() returns error? {
    string stored = check bindAndReadString(
            `INSERT INTO BindingTypes (row_id, timestamp_type) VALUES (40, ${<time:Utc>[BINDING_EPOCH_SECONDS, 0.5]})`,
            `SELECT CAST(timestamp_type AS VARCHAR(30)) FROM BindingTypes WHERE row_id = 40`);
    test:assertTrue(strings:startsWith(stored, "2021-02-03 10:20:30.5"), stored);
}

@test:Config {
    groups: ["parameter-binding"]
}
function testNonUtcTupleParameter() returns error? {
    [int, int] pair = [1, 2];
    string|error result = bindAndReadString(
            `INSERT INTO BindingTypes (row_id, string_type) VALUES (41, ${pair})`,
            `SELECT string_type FROM BindingTypes WHERE row_id = 41`);
    test:assertTrue(result is DataError, result is error ? result.message() : result);
}

@test:Config {
    groups: ["parameter-binding"]
}
function testCivilArrayParameter() returns error? {
    time:Civil[] value = [{year: 2021, month: 2, day: 3, hour: 10, minute: 20, second: 30}];
    string stored = check bindAndReadString(
            `INSERT INTO BindingTypes (row_id, timestamp_array) VALUES (50, ${value})`,
            `SELECT CAST(timestamp_array[1] AS VARCHAR(30)) FROM BindingTypes WHERE row_id = 50`);
    test:assertTrue(strings:startsWith(stored, "2021-02-03 10:20:30"), stored);
}

@test:Config {
    groups: ["parameter-binding"]
}
function testTimeOfDayArrayParameter() returns error? {
    time:TimeOfDay[] value = [{hour: 10, minute: 20, second: 30}];
    string stored = check bindAndReadString(
            `INSERT INTO BindingTypes (row_id, time_array) VALUES (51, ${value})`,
            `SELECT CAST(time_array[1] AS VARCHAR(30)) FROM BindingTypes WHERE row_id = 51`);
    test:assertTrue(strings:startsWith(stored, "10:20:30"), stored);
}

@test:Config {
    groups: ["parameter-binding"]
}
function testInvalidDateReturnsConversionError() returns error? {
    time:Date invalid = {year: 2021, month: 2, day: 30};
    DateValue typedInvalid = new (invalid);
    DateValue stringInvalid = new ("2021-02-30");
    DateArrayValue arrayInvalid = new ([invalid]);
    MockClient dbClient = check getMockClient(parameterBindingDb);
    ExecutionResult|Error plain = dbClient->execute(
            `INSERT INTO BindingTypes (row_id, date_type) VALUES (60, ${invalid})`);
    ExecutionResult|Error typed = dbClient->execute(
            `INSERT INTO BindingTypes (row_id, date_type) VALUES (61, ${typedInvalid})`);
    ExecutionResult|Error fromString = dbClient->execute(
            `INSERT INTO BindingTypes (row_id, date_type) VALUES (62, ${stringInvalid})`);
    ExecutionResult|Error array = dbClient->execute(
            `INSERT INTO BindingTypes (row_id, date_array) VALUES (63, ${arrayInvalid})`);
    check dbClient.close();
    test:assertTrue(plain is ConversionError, "time:Date");
    test:assertTrue(typed is ConversionError, "sql:DateValue with time:Date");
    test:assertTrue(fromString is ConversionError, "sql:DateValue with string");
    test:assertTrue(array is ConversionError, "sql:DateArrayValue");
}

@test:Config {
    groups: ["parameter-binding"]
}
function testValidDateStringParameter() returns error? {
    DateValue value = new ("2021-2-3");
    string stored = check bindAndReadString(
            `INSERT INTO BindingTypes (row_id, date_type) VALUES (64, ${value})`,
            `SELECT CAST(date_type AS VARCHAR(30)) FROM BindingTypes WHERE row_id = 64`);
    test:assertEquals(stored, "2021-02-03");
}

@test:Config {
    groups: ["parameter-binding"]
}
function testTimeOfDayKeepsFractionalSeconds() returns error? {
    time:TimeOfDay value = {hour: 10, minute: 20, second: 30.5};
    TimeValue typed = new ({hour: 10, minute: 20, second: 30.25});
    string stored = check bindAndReadString(
            `INSERT INTO BindingTypes (row_id, time6_type) VALUES (70, ${value})`,
            `SELECT CAST(time6_type AS VARCHAR(30)) FROM BindingTypes WHERE row_id = 70`);
    string typedStored = check bindAndReadString(
            `INSERT INTO BindingTypes (row_id, time6_type) VALUES (71, ${typed})`,
            `SELECT CAST(time6_type AS VARCHAR(30)) FROM BindingTypes WHERE row_id = 71`);
    test:assertTrue(strings:startsWith(stored, "10:20:30.5"), "time:TimeOfDay " + stored);
    test:assertTrue(strings:startsWith(typedStored, "10:20:30.25"), "sql:TimeValue " + typedStored);
}

@test:Config {
    groups: ["parameter-binding"]
}
function testXmlParameterBindsSerialization() returns error? {
    xml value = xml `<a>1</a>`;
    string stored = check bindAndReadString(
            `INSERT INTO BindingTypes (row_id, string_type) VALUES (80, ${value})`,
            `SELECT string_type FROM BindingTypes WHERE row_id = 80`);
    test:assertEquals(stored, "<a>1</a>");
}

@test:Config {
    groups: ["parameter-binding"]
}
function testTextValueWithCharacterChannel() returns error? {
    TextValue value = new (check getClobColumnChannel());
    string stored = check bindAndReadString(
            `INSERT INTO BindingTypes (row_id, string_type) VALUES (90, ${value})`,
            `SELECT string_type FROM BindingTypes WHERE row_id = 90`);
    test:assertEquals(stored, "very long text");
}
