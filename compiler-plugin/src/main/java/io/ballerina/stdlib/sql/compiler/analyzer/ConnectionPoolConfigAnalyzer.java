/*
 * Copyright (c) 2021, WSO2 Inc. (http://www.wso2.org) All Rights Reserved.
 *
 * WSO2 Inc. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package io.ballerina.stdlib.sql.compiler.analyzer;

import io.ballerina.compiler.api.symbols.ModuleSymbol;
import io.ballerina.compiler.api.symbols.Symbol;
import io.ballerina.compiler.api.symbols.TypeDescKind;
import io.ballerina.compiler.api.symbols.TypeReferenceTypeSymbol;
import io.ballerina.compiler.api.symbols.TypeSymbol;
import io.ballerina.compiler.api.symbols.UnionTypeSymbol;
import io.ballerina.compiler.api.symbols.VariableSymbol;
import io.ballerina.compiler.syntax.tree.ExpressionNode;
import io.ballerina.compiler.syntax.tree.MappingConstructorExpressionNode;
import io.ballerina.compiler.syntax.tree.MappingFieldNode;
import io.ballerina.compiler.syntax.tree.ModuleVariableDeclarationNode;
import io.ballerina.compiler.syntax.tree.SeparatedNodeList;
import io.ballerina.compiler.syntax.tree.SpecificFieldNode;
import io.ballerina.compiler.syntax.tree.VariableDeclarationNode;
import io.ballerina.projects.plugins.AnalysisTask;
import io.ballerina.projects.plugins.SyntaxNodeAnalysisContext;
import io.ballerina.stdlib.sql.compiler.Constants;
import io.ballerina.stdlib.sql.compiler.SQLDiagnosticsCodes;
import io.ballerina.stdlib.sql.compiler.Utils;
import io.ballerina.tools.diagnostics.DiagnosticFactory;
import io.ballerina.tools.diagnostics.DiagnosticInfo;

import java.math.BigDecimal;
import java.util.Optional;

import static io.ballerina.stdlib.sql.compiler.Constants.BALLERINA;
import static io.ballerina.stdlib.sql.compiler.Constants.CONNECTION_POOL;
import static io.ballerina.stdlib.sql.compiler.Constants.SQL;
import static io.ballerina.stdlib.sql.compiler.Constants.UNNECESSARY_CHARS_REGEX;
import static io.ballerina.stdlib.sql.compiler.SQLDiagnosticsCodes.SQL_101;
import static io.ballerina.stdlib.sql.compiler.SQLDiagnosticsCodes.SQL_102;
import static io.ballerina.stdlib.sql.compiler.SQLDiagnosticsCodes.SQL_103;

/**
 * ConnectionPoolConfigAnalyzer.
 */
public class ConnectionPoolConfigAnalyzer implements AnalysisTask<SyntaxNodeAnalysisContext> {

    private static final BigDecimal MIN_CONNECTION_LIFE_TIME = BigDecimal.valueOf(30);

    @Override
    public void perform(SyntaxNodeAnalysisContext ctx) {

        if (Utils.hasCompilationErrors(ctx)) {
            return;
        }

        Optional<Symbol> varSymOptional = ctx.semanticModel()
                .symbol(ctx.node());
        if (varSymOptional.isPresent()) {
            TypeSymbol typeSymbol = ((VariableSymbol) varSymOptional.get()).typeDescriptor();
            if (!isConnectionPoolVariable(typeSymbol)) {
                return;
            }

            // Initiated with a record
            Optional<ExpressionNode> optionalInitializer;
            if ((ctx.node() instanceof VariableDeclarationNode)) {
                // Function level variables
                optionalInitializer = ((VariableDeclarationNode) ctx.node()).initializer();
            } else {
                // Module level variables
                optionalInitializer = ((ModuleVariableDeclarationNode) ctx.node()).initializer();
            }
            if (optionalInitializer.isEmpty()) {
                return;
            }
            ExpressionNode initializer = optionalInitializer.get();
            if (!(initializer instanceof MappingConstructorExpressionNode)) {
                return;
            }

            SeparatedNodeList<MappingFieldNode> fields =
                    ((MappingConstructorExpressionNode) initializer).fields();
            for (MappingFieldNode field : fields) {
                if (!(field instanceof SpecificFieldNode)) {
                    continue;
                }
                SpecificFieldNode specificFieldNode = (SpecificFieldNode) field;
                Optional<ExpressionNode> valueExpr = specificFieldNode.valueExpr();
                if (valueExpr.isEmpty()) {
                    continue;
                }
                String name = specificFieldNode.fieldName().toString()
                        .trim().replaceAll(UNNECESSARY_CHARS_REGEX, "");
                validateConnectionPool(ctx, name, valueExpr.get());
            }
        }
    }

    private void validateConnectionPool(SyntaxNodeAnalysisContext ctx, String name, ExpressionNode valueNode) {
        Optional<BigDecimal> value = Utils.getNumericLiteralValue(valueNode);
        if (value.isEmpty()) {
            return;
        }
        switch (name) {
            case Constants.ConnectionPool.MAX_OPEN_CONNECTIONS:
                if (value.get().compareTo(BigDecimal.ONE) < 0) {
                    reportDiagnostic(ctx, SQL_101, valueNode);
                }
                break;
            case Constants.ConnectionPool.MIN_IDLE_CONNECTIONS:
                if (value.get().signum() < 0) {
                    reportDiagnostic(ctx, SQL_102, valueNode);
                }
                break;
            case Constants.ConnectionPool.MAX_CONNECTION_LIFE_TIME:
                if (value.get().signum() < 0 ||
                        (value.get().signum() > 0 && value.get().compareTo(MIN_CONNECTION_LIFE_TIME) < 0)) {
                    reportDiagnostic(ctx, SQL_103, valueNode);
                }
                break;
            default:
                // Can ignore all other fields
        }
    }

    private void reportDiagnostic(SyntaxNodeAnalysisContext ctx, SQLDiagnosticsCodes code, ExpressionNode valueNode) {
        DiagnosticInfo diagnosticInfo = new DiagnosticInfo(code.getCode(), code.getMessage(), code.getSeverity());
        ctx.reportDiagnostic(DiagnosticFactory.createDiagnostic(diagnosticInfo, valueNode.location()));
    }

    private boolean isConnectionPoolVariable(TypeSymbol type) {
        if (type.typeKind() == TypeDescKind.UNION) {
            return ((UnionTypeSymbol) type).memberTypeDescriptors().stream()
                    .filter(typeDescriptor -> typeDescriptor instanceof TypeReferenceTypeSymbol)
                    .map(typeReferenceTypeSymbol -> (TypeReferenceTypeSymbol) typeReferenceTypeSymbol)
                    .anyMatch(this::isSQLConnectionPoolVariable);
        }
        if (type.typeKind() == TypeDescKind.TYPE_REFERENCE) {
            return isSQLConnectionPoolVariable((TypeReferenceTypeSymbol) type);
        }
        return false;
    }

    private boolean isSQLConnectionPoolVariable(TypeReferenceTypeSymbol typeSymbol) {
        if (typeSymbol.typeDescriptor().typeKind() == TypeDescKind.RECORD) {
            ModuleSymbol moduleSymbol = typeSymbol.getModule().get();
            return SQL.equals(moduleSymbol.getName().get()) && BALLERINA.equals(moduleSymbol.id().orgName())
                    && typeSymbol.definition().getName().get().equals(CONNECTION_POOL);
        }
        return false;
    }
}
