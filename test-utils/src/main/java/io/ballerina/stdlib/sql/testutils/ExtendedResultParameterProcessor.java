/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com).
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.stdlib.sql.testutils;

import io.ballerina.runtime.api.creators.ValueCreator;
import io.ballerina.runtime.api.types.Type;
import io.ballerina.runtime.api.types.TypeTags;
import io.ballerina.stdlib.sql.exception.DataError;
import io.ballerina.stdlib.sql.parameterprocessor.DefaultResultParameterProcessor;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;

/**
 * A result processor that, like a connector, adds the `decimal` target type for `BIGINT` columns.
 */
public class ExtendedResultParameterProcessor extends DefaultResultParameterProcessor {
    private static final ExtendedResultParameterProcessor INSTANCE = new ExtendedResultParameterProcessor();

    static ExtendedResultParameterProcessor getProcessor() {
        return INSTANCE;
    }

    @Override
    public boolean isSupportedTargetType(int sqlType, String sqlTypeName, Type type) {
        if (sqlType == Types.BIGINT && type.getTag() == TypeTags.DECIMAL_TAG) {
            return true;
        }
        return super.isSupportedTargetType(sqlType, sqlTypeName, type);
    }

    @Override
    public Object processLongResult(ResultSet resultSet, int columnIndex, int sqlType, Type ballerinaType)
            throws DataError, SQLException {
        if (ballerinaType.getTag() == TypeTags.DECIMAL_TAG) {
            BigDecimal value = resultSet.getBigDecimal(columnIndex);
            return value == null ? null : ValueCreator.createDecimalValue(value);
        }
        return super.processLongResult(resultSet, columnIndex, sqlType, ballerinaType);
    }
}
