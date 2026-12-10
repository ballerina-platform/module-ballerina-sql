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

import io.ballerina.runtime.api.Module;
import io.ballerina.runtime.api.creators.TypeCreator;
import io.ballerina.runtime.api.types.PredefinedTypes;
import io.ballerina.runtime.api.types.RecordType;
import io.ballerina.runtime.api.types.StructureType;
import io.ballerina.runtime.api.types.TypeTags;
import io.ballerina.runtime.api.utils.TypeUtils;
import io.ballerina.stdlib.sql.TestUtils;
import io.ballerina.stdlib.sql.exception.TypeMismatchError;
import org.testng.annotations.Test;

import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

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
    void selectUnionMemberTypeOfTemporalRecordTest() throws TypeMismatchError {
        Module module = new Module("test", "sql_test", "1");
        RecordType randomType = TypeCreator.createRecordType("RandomType", module, 0, true, 0);
        RecordType dateType = TypeCreator.createRecordType("Date", module, 0, true, 0);

        assertEquals(Utils.selectUnionMemberType(Types.DATE,
                TypeCreator.createUnionType(PredefinedTypes.TYPE_INT, randomType)).getTag(), TypeTags.INT_TAG);
        assertThrows(TypeMismatchError.class, () -> Utils.selectUnionMemberType(Types.DATE,
                TypeCreator.createUnionType(PredefinedTypes.TYPE_INT, dateType)));
    }

    @Test
    void selectUnionMemberTypeOfOtherJdbcTypeTest() throws TypeMismatchError {
        assertEquals(Utils.selectUnionMemberType(Types.OTHER,
                TypeCreator.createUnionType(PredefinedTypes.TYPE_INT, PredefinedTypes.TYPE_STRING)).getTag(),
                TypeTags.STRING_TAG);
    }
}
