package com.studioquack.sqs.engine.expression;

import com.studioquack.common.dto.flow.ParameterDto;
import com.studioquack.common.dto.flow.TemplateDto;
import com.studioquack.sqs.execution.context.ExecutionContext;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * dispatch input-prep: resolve {@code $(…)} references inside the current node's
 * <em>configuration-parameter string values</em> before secrets materialisation.
 *
 * <p>Mutates the in-memory {@code currentNode} snapshot only. Leaves {@code $secretRef}
 * placeholders untouched ({@link ExpressionResolver#substituteInString}). Does not touch
 * {@code prepared.inputVariables} — config params are not copied into that port map.
 */
public final class ConfigParameterExpressionResolver {

    private ConfigParameterExpressionResolver() {
    }

    /**
     * Walks {@code ctx.currentNode.data.configurationParameters} and substitutes any
     * String value that contains {@code $(}. Non-string values (e.g. secret object
     * wrappers) are left unchanged.
     */
    public static void resolveInCurrentNode(ExecutionContext ctx, ExpressionResolver expressionResolver) {
        resolveInCurrentNodeWithTracking(ctx, expressionResolver);
    }

    /**
     * Substitutes {@code $(…)} expressions in {@code ctx.currentNode.data.configurationParameters}
     * and returns the 0-based indices of parameters whose values were dynamically computed so later
     * secret resolution can skip those slots (preventing dynamic {@code $secretRef} reflection).
     */
    public static Set<Integer> resolveInCurrentNodeWithTracking(ExecutionContext ctx,
                                                                ExpressionResolver expressionResolver) {
        if (ctx == null || expressionResolver == null || ctx.getCurrentNode() == null) {
            return Set.of();
        }
        TemplateDto data = ctx.getCurrentNode().getData();
        if (data == null) {
            return Set.of();
        }
        List<ParameterDto> params = data.getConfigurationParameters();
        if (params == null || params.isEmpty()) {
            return Set.of();
        }
        Set<Integer> substitutedIndices = new LinkedHashSet<>();
        for (int i = 0; i < params.size(); i++) {
            ParameterDto param = params.get(i);
            if (param == null) {
                continue;
            }
            Object value = param.getValue();
            // Only plain strings carry $(…) authored refs; $secretRef object maps stay intact.
            if (value instanceof String s && s.contains("$(")) {
                substitutedIndices.add(i);
                param.setValue(expressionResolver.substituteInString(s, ctx));
            }
        }
        return Collections.unmodifiableSet(substitutedIndices);
    }
}
