/*
 *  Copyright (c) 2021, WSO2 Inc. (http://www.wso2.org) All Rights Reserved.
 *
 *  WSO2 Inc. licenses this file to you under the Apache License,
 *  Version 2.0 (the "License"); you may not use this file except
 *  in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package io.ballerina.stdlib.sql.utils;

import io.ballerina.runtime.api.types.PredefinedTypes;
import io.ballerina.runtime.api.types.StructureType;
import io.ballerina.runtime.api.utils.TypeUtils;
import io.ballerina.stdlib.sql.TestUtils;
import io.ballerina.stdlib.sql.parameterprocessor.DefaultResultParameterProcessor;
import org.testng.annotations.Test;

import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.TimeZone;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

/**
 * Utils class test.
 *
 * @since 0.6.0-beta.2
 */
public class UtilsTest {

    @Test
    void createTimeStructTest() {
        try {
            Utils.createTimeStruct(1400020000);
        } catch (UnsupportedOperationException e) {
            assertEquals(e.getMessage(), "java.lang.UnsupportedOperationException");
        }
    }

    @Test
    void getDefaultRecordTypeTest() {
        PrimitiveTypeColumnDefinition columnDefinition1 = new TestUtils.ExtendedColumnDefinition("int_type",
                2, "INT", false, 1, null, TypeUtils.getType(4));
        PrimitiveTypeColumnDefinition columnDefinition2 = new TestUtils.ExtendedColumnDefinition("string_type",
                2, "STRING", false, 1, null, TypeUtils.getType(12));
        List<PrimitiveTypeColumnDefinition> list = new ArrayList<>();
        list.add(columnDefinition1);
        list.add(columnDefinition2);
        StructureType structureType = Utils.getDefaultRecordType(list);
        assertEquals(structureType.getFlags(), 0);
    }

    @Test
    void getResultReadsFloatColumnAsDoubleTest() throws Exception {
        ResultSet resultSet = (ResultSet) Proxy.newProxyInstance(ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "getFloat" -> 1.1f;
                    case "getDouble" -> 1.1d;
                    case "wasNull" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        PrimitiveTypeColumnDefinition floatColumn = new PrimitiveTypeColumnDefinition("float_type", Types.FLOAT,
                "FLOAT", true, 1, "float_type", PredefinedTypes.TYPE_FLOAT);
        PrimitiveTypeColumnDefinition realColumn = new PrimitiveTypeColumnDefinition("real_type", Types.REAL,
                "REAL", true, 1, "real_type", PredefinedTypes.TYPE_FLOAT);
        assertEquals(Utils.getResult(resultSet, 1, floatColumn, DefaultResultParameterProcessor.getInstance()), 1.1d);
        assertEquals(Utils.getResult(resultSet, 1, realColumn, DefaultResultParameterProcessor.getInstance()),
                (double) 1.1f);
    }

    @Test
    void zonelessTimestampKeepsFieldsTest() {
        ZonelessTimestamp timestamp = new ZonelessTimestamp(LocalDateTime.of(2021, 3, 14, 2, 30, 5, 120000000));
        assertEquals(timestamp.toLocalDateTime(), LocalDateTime.of(2021, 3, 14, 2, 30, 5, 120000000));
        assertEquals(timestamp.toString(), "2021-03-14 02:30:05.12");
        Locale defaultLocale = Locale.getDefault();
        Locale.setDefault(Locale.forLanguageTag("ar-EG"));
        try {
            assertEquals(timestamp.toString(), "2021-03-14 02:30:05.12");
        } finally {
            Locale.setDefault(defaultLocale);
        }
        assertEquals(new ZonelessTimestamp(LocalDateTime.of(2021, 3, 14, 2, 30)).toString(),
                "2021-03-14 02:30:00.0");
    }

    @Test
    void readsTimestampsInDaylightSavingGapTest() throws Exception {
        TimeZone defaultZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
        // 2021-03-14 02:30 does not exist in America/New_York.
        LocalDateTime gapTime = LocalDateTime.of(2021, 3, 14, 2, 30);
        try (Connection connection = DriverManager.getConnection("jdbc:hsqldb:mem:zoneless", "SA", "");
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE PROCEDURE gap_time(OUT o TIMESTAMP) BEGIN ATOMIC " +
                    "SET o = TIMESTAMP '2021-03-14 02:30:00'; END");
            try (ResultSet resultSet = statement.executeQuery("SELECT TIMESTAMP '2021-03-14 02:30:00', " +
                    "ARRAY[TIMESTAMP '2021-03-14 02:30:00', NULL] FROM (VALUES (0))")) {
                resultSet.next();
                Timestamp timestamp = Utils.getTimestamp(resultSet, 1);
                assertEquals(timestamp.toLocalDateTime(), gapTime);
                assertEquals(timestamp.toString(), "2021-03-14 02:30:00.0");
                assertEquals(Utils.toUtcEpochMillis(timestamp), 1615689000000L);

                Object[] elements = Utils.getArrayElements(resultSet.getArray(2));
                assertEquals(((Timestamp) elements[0]).toLocalDateTime(), gapTime);
                assertNull(elements[1]);
            }
            try (CallableStatement callableStatement = connection.prepareCall("{call gap_time(?)}")) {
                callableStatement.registerOutParameter(1, Types.TIMESTAMP);
                callableStatement.execute();
                assertEquals(Utils.getTimestamp(callableStatement, 1).toLocalDateTime(), gapTime);
            }
        } finally {
            TimeZone.setDefault(defaultZone);
        }
    }
}
