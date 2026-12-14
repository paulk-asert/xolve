/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package xolve.groovy

import groovy.transform.CompileStatic
import xolve.expr.ClosureSource
import xolve.expr.ExprParser
import org.codehaus.groovy.ast.ASTNode
import org.codehaus.groovy.ast.ClassCodeVisitorSupport
import org.codehaus.groovy.ast.ClassHelper
import org.codehaus.groovy.ast.ClassNode
import org.codehaus.groovy.ast.CodeVisitorSupport
import org.codehaus.groovy.ast.DynamicVariable
import org.codehaus.groovy.ast.Variable
import org.codehaus.groovy.ast.expr.ArgumentListExpression
import org.codehaus.groovy.ast.expr.ClassExpression
import org.codehaus.groovy.ast.expr.ClosureExpression
import org.codehaus.groovy.ast.expr.ConstantExpression
import org.codehaus.groovy.ast.expr.ListExpression
import org.codehaus.groovy.ast.expr.Expression
import org.codehaus.groovy.ast.expr.MapEntryExpression
import org.codehaus.groovy.ast.expr.MapExpression
import org.codehaus.groovy.ast.expr.MethodCallExpression
import org.codehaus.groovy.ast.expr.StaticMethodCallExpression
import org.codehaus.groovy.ast.expr.TupleExpression
import org.codehaus.groovy.ast.expr.VariableExpression
import org.codehaus.groovy.ast.stmt.BlockStatement
import org.codehaus.groovy.ast.stmt.ExpressionStatement
import org.codehaus.groovy.ast.stmt.Statement
import org.codehaus.groovy.control.CompilePhase
import org.codehaus.groovy.control.SourceUnit
import org.codehaus.groovy.syntax.SyntaxException
import org.codehaus.groovy.transform.ASTTransformation
import org.codehaus.groovy.transform.GroovyASTTransformation

/**
 * Xolve expressions written as closures: {@code filter { price > 20 && qty != null }} and
 * {@code project(revenue: { price * qty })}. A global transform, on whenever xolve-groovy is on the
 * compile classpath.
 *
 * <p>Each closure passed to a call named {@code filter}, or as a value of a call named {@code project},
 * is wrapped in {@link ClosureSource#tag}: its body's source text, the captured locals it reads (passed
 * by value, where the closure is made) and where it was written. Xolve parses the text as it parses
 * the string form, so the two mean the same. The closure itself is unchanged, so {@code stream.filter
 * { it > 3 }} behaves as before: at this phase the compiler doesn't know the receiver's type, so the
 * transform can't tell a Xolve call from any other by name.
 *
 * <p>The body is checked here with Xolve's own parser. Where the call is plainly a Xolve query (its
 * receiver chain starts at {@code Query}), a body Xolve can't run is a compile error, and the closure
 * is replaced by its expression outright, since it would never run: so {@code @CompileStatic} code
 * compiles too, where the type checker would read the columns as undeclared variables. Elsewhere the
 * reason is kept in the tag and reported if the closure reaches Xolve.
 *
 * <p>Runs in SEMANTIC_ANALYSIS, after variable scopes are resolved, so a captured local ({@code def min
 * = 20; filter { price > min }}) is told from a column. In a script, a free name that is a binding
 * variable when the closure is made ({@code min = 20}, and every variable of a notebook cell) is a
 * value too, as Groovy would read it ({@link ClosureSource#bind}); the rest are columns.
 */
@CompileStatic
@GroovyASTTransformation(phase = CompilePhase.SEMANTIC_ANALYSIS)
class XolveClosureTransform implements ASTTransformation {
    static final Set<String> EXPRESSION_CALLS = ['filter', 'project'] as Set
    private static final ClassNode CLOSURE_SOURCE = ClassHelper.make(ClosureSource)

    @Override
    void visit(ASTNode[] nodes, SourceUnit source) {
        def visitor = new Visitor(source)
        source.AST.classes.each { ClassNode c -> visitor.visitClass(c) }
    }

    @CompileStatic
    private static class Visitor extends ClassCodeVisitorSupport {
        final SourceUnit source
        private List<String> lines
        private ClassNode current

        Visitor(SourceUnit source) { this.source = source }

        @Override
        void visitClass(ClassNode node) {
            def outer = current
            current = node
            super.visitClass(node)
            current = outer
        }

        @Override protected SourceUnit getSourceUnit() { source }

        @Override
        void visitMethodCallExpression(MethodCallExpression call) {
            super.visitMethodCallExpression(call)
            if (!(call.methodAsString in EXPRESSION_CALLS) || !(call.arguments instanceof TupleExpression)) return
            boolean engine = startsAtQuery(call.objectExpression)
            def args = ((TupleExpression) call.arguments).expressions
            if (call.methodAsString == 'filter') {
                for (int i = 0; i < args.size(); i++) {
                    if (args[i] instanceof ClosureExpression) args[i] = tagged((ClosureExpression) args[i], engine)
                }
            } else {
                // project(revenue: { ... }): named arguments are one map
                args.each { Expression a ->
                    if (a instanceof MapExpression) {
                        ((MapExpression) a).mapEntryExpressions.each { MapEntryExpression e ->
                            if (e.valueExpression instanceof ClosureExpression) {
                                e.valueExpression = tagged((ClosureExpression) e.valueExpression, engine)
                            }
                        }
                    }
                }
            }
        }

        /** {@code Query.parquet(...).filter(...)...}: a receiver chain that starts at the Query class. */
        private static boolean startsAtQuery(Expression e) {
            while (e instanceof MethodCallExpression) e = ((MethodCallExpression) e).objectExpression
            e instanceof ClassExpression && e.type.name == 'xolve.Query'
        }

        private Expression tagged(ClosureExpression closure, boolean engine) {
            String where = "${source.name.tokenize('/\\').last()}:${closure.lineNumber}"
            String refused = null
            String text = null
            Map<String, Variable> captured = [:]
            Expression body = single(closure.code)
            if (closure.parameterSpecified) refused = 'a Xolve expression takes no parameters: name the columns'
            else if (body == null) refused = 'a Xolve expression is a single expression'
            else {
                closure.variableScope.referencedLocalVariablesIterator.each { Variable v -> captured[v.name] = v }
                text = sourceText(body)
                if (text == null) refused = 'the closure has no source text'
                else {
                    try {
                        ExprParser.fromAst(body, captured.collectEntries { k, v -> [k, 0] } as Map<String, Object>)
                    } catch (IllegalArgumentException e) {
                        refused = e.message
                    }
                }
            }
            if (refused && engine) {
                source.errorCollector.addError(new SyntaxException("Not a Xolve expression: $refused", closure.lineNumber, closure.columnNumber,
                    closure.lastLineNumber, closure.lastColumnNumber), source)
            }
            Expression values = new MapExpression(captured.collect { String name, Variable v ->
                new MapEntryExpression(new ConstantExpression(name), new VariableExpression(v))
            })
            // in a script, a free name may be a binding variable (a notebook cell's variables all
            // are): it is then a value, as Groovy would read it, and the rest are columns
            def free = body == null ? [] : freeNames(body)
            if (current?.script && free) {
                values = new StaticMethodCallExpression(CLOSURE_SOURCE, 'bind', new ArgumentListExpression(
                    values, VariableExpression.THIS_EXPRESSION, new ListExpression(free.collect { new ConstantExpression(it) as Expression })))
            }
            // plainly a Xolve query: the closure would never run, so it goes, and with it the body the
            // static type checker would read as undeclared variables
            def call = engine
                ? new StaticMethodCallExpression(CLOSURE_SOURCE, 'expr', new ArgumentListExpression(
                    new ConstantExpression(text), values, new ConstantExpression(where)))
                : new StaticMethodCallExpression(CLOSURE_SOURCE, 'tag', new ArgumentListExpression(
                    closure, new ConstantExpression(text), values, new ConstantExpression(where), new ConstantExpression(refused)))
            call.sourcePosition = closure
            call
        }

        /** Names in the body that aren't locals: columns, or a script's binding variables. */
        private static List<String> freeNames(Expression body) {
            Set<String> names = new LinkedHashSet<>()
            body.visit(new CodeVisitorSupport() {
                @Override
                void visitVariableExpression(VariableExpression v) {
                    if (v.accessedVariable == null || v.accessedVariable instanceof DynamicVariable) names << v.name
                }
            })
            names as List<String>
        }

        private static Expression single(Statement code) {
            def stmts = code instanceof BlockStatement ? ((BlockStatement) code).statements : [code]
            stmts.size() == 1 && stmts[0] instanceof ExpressionStatement ? ((ExpressionStatement) stmts[0]).expression : null
        }

        /** The expression's text as written: Xolve parses it as it parses the string form. */
        private String sourceText(Expression e) {
            if (e.lineNumber < 1 || e.lastLineNumber < e.lineNumber) return null
            if (lines == null) {
                try { lines = source.source.reader.readLines() } catch (IOException ignored) { return null }
            }
            if (e.lastLineNumber > lines.size()) return null
            if (e.lineNumber == e.lastLineNumber) return lines[e.lineNumber - 1].substring(e.columnNumber - 1, e.lastColumnNumber - 1)
            def parts = [lines[e.lineNumber - 1].substring(e.columnNumber - 1)]
            for (int l = e.lineNumber + 1; l < e.lastLineNumber; l++) parts << lines[l - 1]
            parts << lines[e.lastLineNumber - 1].substring(0, e.lastColumnNumber - 1)
            parts.join('\n')
        }
    }
}
