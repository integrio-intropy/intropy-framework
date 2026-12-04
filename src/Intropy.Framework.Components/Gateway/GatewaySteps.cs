using Intropy.Framework.Blocks.Extractor.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Steps;

namespace Intropy.Framework.Components.Gateway;

/// <summary>
/// The steps of one gateway pipeline, being declared: the classes the component writes, named by
/// their role, in the order the pipeline runs them. Each call offers only the steps that may come
/// next, so a declaration that compiles is complete and in order:
/// </summary>
/// <remarks>
/// <code>
/// steps =&gt; steps
///     .Deserialize&lt;OrderDeserializer&gt;()
///     .Extract&lt;CustomerLookup&gt;()      // optional, repeatable, run in order
///     .Validate&lt;OrderValidator&gt;()
///     .Transform&lt;OrderTransformer&gt;()
/// </code>
/// The validator runs after the extract steps, so it can check what they looked up. The steps the
/// framework owns — the idempotency check and record, the serializer, the publisher, the incident
/// routing — are not declared here; the pipeline's rules configure them.
/// </remarks>
/// <typeparam name="TInput">The endpoint's deserialized request body.</typeparam>
/// <typeparam name="TPayload">The published payload: the projection of the component's message.</typeparam>
/// <typeparam name="TCtx">The pipeline\'s context type.</typeparam>
public sealed class GatewaySteps<TInput, TPayload, TCtx>
    where TCtx : Context
{
    internal GatewaySteps()
    {
    }

    /// <summary>The step that deserializes the request body into <typeparamref name="TInput"/>.</summary>
    /// <typeparam name="TDeserializer">The deserializer, deriving from
    /// <see cref="DeserializeStep{T,TCtx}"/>.</typeparam>
    /// <returns>The steps, to name the extract steps, if any, and the validator.</returns>
    public DeserializedGatewaySteps<TInput, TPayload, TCtx> Deserialize<TDeserializer>()
        where TDeserializer : DeserializeStep<TInput, TCtx> =>
        new(typeof(TDeserializer), []);
}

/// <summary>A gateway pipeline's steps after the deserializer: any extract steps, then the
/// validator.</summary>
/// <typeparam name="TInput">The endpoint's deserialized request body.</typeparam>
/// <typeparam name="TPayload">The published payload.</typeparam>
/// <typeparam name="TCtx">The pipeline\'s context type.</typeparam>
public sealed class DeserializedGatewaySteps<TInput, TPayload, TCtx>
    where TCtx : Context
{
    private readonly Type _deserializer;
    private readonly IReadOnlyList<Type> _extractors;

    internal DeserializedGatewaySteps(Type deserializer, IReadOnlyList<Type> extractors) =>
        (_deserializer, _extractors) = (deserializer, extractors);

    /// <summary>A step that enriches the deserialized <typeparamref name="TInput"/> — with data from
    /// another system, say. Optional; several run in the order declared, after the deserializer and
    /// before the validator.</summary>
    /// <typeparam name="TExtractor">The extract step, deriving from
    /// <see cref="ExtractStep{TInput,TCtx}"/>, whose failures are business incidents, or from
    /// <see cref="TechnicalExtractStep{TInput,TCtx}"/>, whose failures are technical.</typeparam>
    /// <returns>The steps, to name further extract steps and the validator.</returns>
    public DeserializedGatewaySteps<TInput, TPayload, TCtx> Extract<TExtractor>()
        where TExtractor : class, IExtractStep<TInput, TCtx> =>
        new(_deserializer, [.. _extractors, typeof(TExtractor)]);

    /// <summary>The step that validates <typeparamref name="TInput"/>, including what the extract
    /// steps added.</summary>
    /// <typeparam name="TValidator">The validator, deriving from <see cref="ValidateStep{T,TCtx}"/>.</typeparam>
    /// <returns>The steps, to name the transformer.</returns>
    public ValidatedGatewaySteps<TInput, TPayload, TCtx> Validate<TValidator>()
        where TValidator : ValidateStep<TInput, TCtx> =>
        new(_deserializer, _extractors, typeof(TValidator));
}

/// <summary>A gateway pipeline's steps after the validator: the transformer comes next.</summary>
/// <typeparam name="TInput">The endpoint's deserialized request body.</typeparam>
/// <typeparam name="TPayload">The published payload.</typeparam>
/// <typeparam name="TCtx">The pipeline\'s context type.</typeparam>
public sealed class ValidatedGatewaySteps<TInput, TPayload, TCtx>
    where TCtx : Context
{
    private readonly Type _deserializer;
    private readonly IReadOnlyList<Type> _extractors;
    private readonly Type _validator;

    internal ValidatedGatewaySteps(Type deserializer, IReadOnlyList<Type> extractors, Type validator) =>
        (_deserializer, _extractors, _validator) = (deserializer, extractors, validator);

    /// <summary>The step that transforms <typeparamref name="TInput"/> to the published
    /// <typeparamref name="TPayload"/>; the last step the component declares.</summary>
    /// <typeparam name="TTransformer">The transformer, deriving from
    /// <see cref="TransformStep{TInput,TOutput,TCtx}"/>.</typeparam>
    /// <returns>The declared steps.</returns>
    public DeclaredGatewaySteps<TInput, TPayload, TCtx> Transform<TTransformer>()
        where TTransformer : TransformStep<TInput, TPayload, TCtx> =>
        new(_deserializer, _extractors, _validator, typeof(TTransformer));
}

/// <summary>A gateway pipeline's declared steps, complete: what
/// <see cref="GatewayPipelineDeclaration{TInput,TPayload,TCtx}.Steps"/> takes.</summary>
/// <typeparam name="TInput">The endpoint's deserialized request body.</typeparam>
/// <typeparam name="TPayload">The published payload.</typeparam>
/// <typeparam name="TCtx">The pipeline\'s context type.</typeparam>
public sealed class DeclaredGatewaySteps<TInput, TPayload, TCtx>
    where TCtx : Context
{
    internal DeclaredGatewaySteps(Type deserializer, IReadOnlyList<Type> extractors, Type validator, Type transformer) =>
        (Deserializer, Extractors, Validator, Transformer) = (deserializer, extractors, validator, transformer);

    internal Type Deserializer { get; }

    /// <summary>The extract steps, in the order they run.</summary>
    internal IReadOnlyList<Type> Extractors { get; }

    internal Type Validator { get; }

    internal Type Transformer { get; }

    /// <summary>Every step class, in the order the pipeline runs them.</summary>
    internal IEnumerable<Type> All => [Deserializer, .. Extractors, Validator, Transformer];
}
