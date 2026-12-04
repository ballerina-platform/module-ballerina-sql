// Copyright (c) 2026, Choreo Labs LLC. (https://choreolabs.com).
//
// Choreo Labs licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/sql;

int zero = 0;
record {| int maxOpenConnections; |} base = {maxOpenConnections: 0};

sql:ConnectionPool hexInvalid = {maxOpenConnections: 0x0};
sql:ConnectionPool hexValid = {maxOpenConnections: 0x10};
sql:ConnectionPool negativeHex = {minIdleConnections: -0x1};
sql:ConnectionPool outOfRange = {maxOpenConnections: 99999999999};
sql:ConnectionPool negativeOutOfRange = {minIdleConnections: -99999999999};
sql:ConnectionPool variable = {maxOpenConnections: zero};
sql:ConnectionPool negatedVariable = {maxOpenConnections: -zero};
sql:ConnectionPool spread = {...base, minIdleConnections: 0};
sql:ConnectionPool lifeTimeZero = {maxConnectionLifeTime: 0};
sql:ConnectionPool lifeTimeSuffix = {maxConnectionLifeTime: 29.9d};
sql:ConnectionPool lifeTimeExponent = {maxConnectionLifeTime: 3e1};
sql:ConnectionPool lifeTimeNegative = {maxConnectionLifeTime: -0.5};
sql:ConnectionPool quotedName = {"maxOpenConnections": 0};

public function main() {
    int maxOpenConnections = 0;
    sql:ConnectionPool shorthand = {maxOpenConnections};
    sql:ConnectionPool local = {maxOpenConnections: 0x0, minIdleConnections: 0, maxConnectionLifeTime: 0};
    sql:ConnectionPool localValid = {maxOpenConnections: 1, minIdleConnections: 0x0, maxConnectionLifeTime: 30};
}

sql:ConnectionPool lifeTimeRounded = {maxConnectionLifeTime: 29.999999999999999999999999999999999d};
sql:ConnectionPool lifeTimeUnderflow = {maxConnectionLifeTime: -1e-6144d};
sql:ConnectionPool unaryPlus = {maxOpenConnections: +0};
