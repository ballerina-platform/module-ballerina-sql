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
import ballerina/time;

type Rec record {
    int id;
};

type Xml xml;

type XmlAlias Xml;

type Civil time:Civil;

type CivilAlias Civil;

type Int int;

public function main() returns error? {
    typedesc<int> intType = int;
    sql:IntegerOutParameter intOut = new;
    int intVal = check intOut.get(intType);

    sql:StructOutParameter structOut = new;
    Rec rec = check structOut.get(Rec);

    sql:XMLOutParameter xmlOut = new;
    xml xmlVal = check xmlOut.get(Xml);
    xmlVal = check xmlOut.get(XmlAlias);

    sql:TimestampOutParameter timestampOut = new;
    time:Civil civil = check timestampOut.get(CivilAlias);

    sql:XMLOutParameter invalidXmlOut = new;
    int invalidVal = check invalidXmlOut.get(Int);
}
