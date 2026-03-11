import type {
	IExecuteFunctions,
	ILoadOptionsFunctions,
	INodeExecutionData,
	INodeListSearchResult,
	INodeType,
	INodeTypeDescription,
} from 'n8n-workflow';
import { NodeConnectionTypes, NodeOperationError } from 'n8n-workflow';
import { GrpcReflectionClient } from './GrpcReflectionClient';
import { DynamicGrpcClient, type GrpcCallOptions } from './DynamicGrpcClient';

function getMethodType(method: { clientStreaming: boolean; serverStreaming: boolean }): string {
	if (method.clientStreaming && method.serverStreaming) return 'bidirectional-streaming';
	if (method.clientStreaming) return 'client-streaming';
	if (method.serverStreaming) return 'server-streaming';
	return 'unary';
}

export class GrpcConsumer implements INodeType {
	description: INodeTypeDescription = {
		displayName: 'gRPC Consumer',
		name: 'grpcConsumer',
		icon: 'file:grpc.svg',
		group: ['transform'],
		version: 1,
		subtitle: '={{$parameter["operation"]}}',
		description:
			'Consume gRPC services using automatic discovery via Server Reflection. No .proto files needed.',
		defaults: {
			name: 'gRPC Consumer',
		},
		inputs: [NodeConnectionTypes.Main],
		outputs: [NodeConnectionTypes.Main],
		usableAsTool: true,
		properties: [
			// --- Server Connection ---
			{
				displayName: 'Server Address',
				name: 'serverAddress',
				type: 'string',
				default: 'localhost:50051',
				required: true,
				placeholder: 'e.g. localhost:50051',
				description:
					'The gRPC server address in host:port format. The server must have Server Reflection enabled.',
			},
			// --- Operation ---
			{
				displayName: 'Operation',
				name: 'operation',
				type: 'options',
				noDataExpression: true,
				options: [
					{
						name: 'Discover Services',
						value: 'discoverServices',
						description: 'List all available services and their methods on the gRPC server',
						action: 'Discover available gRPC services and methods',
					},
					{
						name: 'Invoke Method',
						value: 'invokeMethod',
						description: 'Call a specific gRPC method on the server',
						action: 'Invoke a gRPC method',
					},
				],
				default: 'discoverServices',
			},
			// --- Discover Services Options ---
			{
				displayName: 'Include Method Details',
				name: 'includeMethodDetails',
				type: 'boolean',
				default: true,
				description:
					'Whether to include detailed method information (input/output types, streaming info) for each service',
				displayOptions: {
					show: {
						operation: ['discoverServices'],
					},
				},
			},
			{
				displayName: 'Include Input Schema',
				name: 'includeInputSchema',
				type: 'boolean',
				default: false,
				description:
					'Whether to include the input message schema (field names, types) for each method',
				displayOptions: {
					show: {
						operation: ['discoverServices'],
						includeMethodDetails: [true],
					},
				},
			},
			// --- Invoke Method Options ---
			{
				displayName: 'Service Name',
				name: 'serviceName',
				type: 'resourceLocator',
				default: { mode: 'list', value: '' },
				required: true,
				description: 'The gRPC service to call',
				displayOptions: {
					show: {
						operation: ['invokeMethod'],
					},
				},
				modes: [
					{
						displayName: 'From List',
						name: 'list',
						type: 'list',
						typeOptions: {
							searchListMethod: 'getServices',
							searchable: true,
						},
					},
					{
						displayName: 'By Name',
						name: 'name',
						type: 'string',
						placeholder: 'e.g. mypackage.MyService',
					},
				],
			},
			{
				displayName: 'Method Name',
				name: 'methodName',
				type: 'resourceLocator',
				default: { mode: 'list', value: '' },
				required: true,
				description: 'The gRPC method to invoke',
				displayOptions: {
					show: {
						operation: ['invokeMethod'],
					},
				},
				modes: [
					{
						displayName: 'From List',
						name: 'list',
						type: 'list',
						typeOptions: {
							searchListMethod: 'getMethods',
							searchable: true,
						},
					},
					{
						displayName: 'By Name',
						name: 'name',
						type: 'string',
						placeholder: 'e.g. GetUser',
					},
				],
			},
			{
				displayName: 'Request Data',
				name: 'requestData',
				type: 'json',
				default: '{}',
				required: true,
				description:
					'JSON data to send as the request message. Use "Discover Services" with "Include Input Schema" to see the expected fields.',
				displayOptions: {
					show: {
						operation: ['invokeMethod'],
					},
				},
			},
			// --- Advanced Options ---
			{
				displayName: 'Options',
				name: 'options',
				type: 'collection',
				placeholder: 'Add Option',
				default: {},
				options: [
					{
						displayName: 'Timeout (Ms)',
						name: 'timeoutMs',
						type: 'number',
						default: 30000,
						description: 'Timeout in milliseconds for the gRPC call',
						typeOptions: {
							minValue: 1000,
						},
					},
					{
						displayName: 'Metadata',
						name: 'metadata',
						type: 'fixedCollection',
						typeOptions: {
							multipleValues: true,
						},
						default: {},
						description: 'Additional gRPC metadata (headers) to send with the request',
						options: [
							{
								name: 'entries',
								displayName: 'Metadata Entry',
								values: [
									{
										displayName: 'Key',
										name: 'key',
										type: 'string',
										default: '',
									},
									{
										displayName: 'Value',
										name: 'value',
										type: 'string',
										default: '',
									},
								],
							},
						],
					},
				],
			},
		],
	};

	methods = {
		listSearch: {
			async getServices(
				this: ILoadOptionsFunctions,
				filter?: string,
			): Promise<INodeListSearchResult> {
				const serverAddress = this.getNodeParameter('serverAddress', '') as string;
				if (!serverAddress) {
					return { results: [] };
				}

				const client = new GrpcReflectionClient(serverAddress);
				try {
					const services = await client.listServices();
					let results = services.map((s) => ({
						name: s.name,
						value: s.name,
					}));

					if (filter) {
						const lowerFilter = filter.toLowerCase();
						results = results.filter((r) => r.name.toLowerCase().includes(lowerFilter));
					}

					return { results };
				} finally {
					client.close();
				}
			},

			async getMethods(
				this: ILoadOptionsFunctions,
				filter?: string,
			): Promise<INodeListSearchResult> {
				const serverAddress = this.getNodeParameter('serverAddress', '') as string;
				const serviceNameParam = this.getNodeParameter('serviceName', {}) as {
					value: string;
					mode: string;
				};

				const serviceName =
					typeof serviceNameParam === 'string' ? serviceNameParam : serviceNameParam?.value || '';

				if (!serverAddress || !serviceName) {
					return { results: [] };
				}

				const client = new GrpcReflectionClient(serverAddress);
				try {
					const detail = await client.getServiceDetail(serviceName);
					let results = detail.methods.map((m) => ({
						name: `${m.name} (${m.clientStreaming ? 'client-stream' : ''}${m.clientStreaming && m.serverStreaming ? '/' : ''}${m.serverStreaming ? 'server-stream' : ''}${!m.clientStreaming && !m.serverStreaming ? 'unary' : ''})`,
						value: m.name,
						description: `Input: ${m.inputType} → Output: ${m.outputType}`,
					}));

					if (filter) {
						const lowerFilter = filter.toLowerCase();
						results = results.filter((r) => r.name.toLowerCase().includes(lowerFilter));
					}

					return { results };
				} finally {
					client.close();
				}
			},
		},
	};

	async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
		const items = this.getInputData();
		const returnData: INodeExecutionData[] = [];

		const serverAddress = this.getNodeParameter('serverAddress', 0) as string;
		const operation = this.getNodeParameter('operation', 0) as string;

		for (let i = 0; i < items.length; i++) {
			try {
				if (operation === 'discoverServices') {
					const includeMethodDetails = this.getNodeParameter('includeMethodDetails', i) as boolean;
					const includeInputSchema = this.getNodeParameter(
						'includeInputSchema',
						i,
						false,
					) as boolean;

					const reflectionClient = new GrpcReflectionClient(serverAddress);
					try {
						const services = await reflectionClient.listServices();

						if (!includeMethodDetails) {
							// Simple list of service names
							returnData.push({
								json: {
									services: services.map((s) => s.name),
									count: services.length,
									server: serverAddress,
								},
							});
						} else {
							// Detailed service info with methods
							const serviceDetails = [];
							for (const service of services) {
								const detail = await reflectionClient.getServiceDetail(service.name);

								const methods = [];
								for (const method of detail.methods) {
									const methodInfo: Record<string, unknown> = {
										name: method.name,
										fullName: method.fullName,
										inputType: method.inputType,
										outputType: method.outputType,
										clientStreaming: method.clientStreaming,
										serverStreaming: method.serverStreaming,
										type: getMethodType(method),
									};

									if (includeInputSchema) {
										try {
											const schema = await reflectionClient.getMessageSchema(method.inputType);
											methodInfo.inputSchema = schema;

											const template = await reflectionClient.generateMessageTemplate(
												method.inputType,
											);
											methodInfo.inputTemplate = template;
										} catch {
											methodInfo.inputSchema = null;
											methodInfo.inputTemplate = null;
										}
									}

									methods.push(methodInfo);
								}

								serviceDetails.push({
									name: service.name,
									methods,
									methodCount: methods.length,
								});
							}

							returnData.push({
								json: {
									services: serviceDetails,
									serviceCount: serviceDetails.length,
									server: serverAddress,
								},
							});
						}
					} finally {
						reflectionClient.close();
					}
				} else if (operation === 'invokeMethod') {
					const serviceNameParam = this.getNodeParameter('serviceName', i) as {
						value: string;
						mode: string;
					};
					const methodNameParam = this.getNodeParameter('methodName', i) as {
						value: string;
						mode: string;
					};
					const requestDataStr = this.getNodeParameter('requestData', i) as string;
					const advancedOptions = this.getNodeParameter('options', i, {}) as {
						timeoutMs?: number;
						metadata?: { entries?: Array<{ key: string; value: string }> };
					};

					const serviceName =
						typeof serviceNameParam === 'string' ? serviceNameParam : serviceNameParam?.value || '';
					const methodName =
						typeof methodNameParam === 'string' ? methodNameParam : methodNameParam?.value || '';

					if (!serviceName) {
						throw new NodeOperationError(this.getNode(), 'Service name is required', {
							itemIndex: i,
						});
					}
					if (!methodName) {
						throw new NodeOperationError(this.getNode(), 'Method name is required', {
							itemIndex: i,
						});
					}

					// Parse request data
					let requestData: Record<string, unknown>;
					try {
						requestData =
							typeof requestDataStr === 'string'
								? (JSON.parse(requestDataStr) as Record<string, unknown>)
								: (requestDataStr as unknown as Record<string, unknown>);
					} catch {
						throw new NodeOperationError(
							this.getNode(),
							'Invalid JSON in Request Data. Please provide valid JSON.',
							{ itemIndex: i },
						);
					}

					// Build call options
					const callOptions: GrpcCallOptions = {};
					if (advancedOptions.timeoutMs) {
						callOptions.timeoutMs = advancedOptions.timeoutMs;
					}
					if (advancedOptions.metadata?.entries) {
						callOptions.metadata = {};
						for (const entry of advancedOptions.metadata.entries) {
							if (entry.key) {
								callOptions.metadata[entry.key] = entry.value;
							}
						}
					}

					// Make the gRPC call
					const grpcClient = new DynamicGrpcClient(serverAddress);
					try {
						const result = await grpcClient.invoke(
							serviceName,
							methodName,
							requestData,
							callOptions,
						);

						returnData.push({
							json: {
								...result.response,
								_grpc: {
									service: serviceName,
									method: methodName,
									server: serverAddress,
								},
							},
						});
					} finally {
						grpcClient.close();
					}
				}
			} catch (error) {
				if (this.continueOnFail()) {
					returnData.push({
						json: {
							error: (error as Error).message,
							_grpc: {
								server: serverAddress,
								operation,
							},
						},
					});
					continue;
				}
				throw new NodeOperationError(this.getNode(), error as Error, {
					itemIndex: i,
				});
			}
		}

		return [returnData];
	}
}
