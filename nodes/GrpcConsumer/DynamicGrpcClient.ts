import * as grpc from '@grpc/grpc-js';
import * as protobuf from 'protobufjs';
import { GrpcReflectionClient, type MethodInfo } from './GrpcReflectionClient';

/**
 * Dynamic gRPC client that uses Server Reflection to discover services
 * and make calls without needing local .proto files.
 */

export interface GrpcCallResult {
	response: Record<string, unknown>;
	metadata?: Record<string, string | string[]>;
	status?: {
		code: number;
		details: string;
	};
}

export interface GrpcCallOptions {
	/** Timeout in milliseconds */
	timeoutMs?: number;
	/** Additional metadata to send */
	metadata?: Record<string, string>;
}

/**
 * Creates a dynamic gRPC client that can invoke any method on a server
 * by using reflection to discover the service definition at runtime.
 */
export class DynamicGrpcClient {
	private reflectionClient: GrpcReflectionClient;
	private serverAddress: string;
	private credentials: grpc.ChannelCredentials;
	private root: protobuf.Root | null = null;

	constructor(serverAddress: string, credentials?: grpc.ChannelCredentials) {
		this.serverAddress = serverAddress;
		this.credentials = credentials || grpc.credentials.createInsecure();
		this.reflectionClient = new GrpcReflectionClient(serverAddress, this.credentials);
	}

	/**
	 * List all available services on the server.
	 */
	async listServices(): Promise<string[]> {
		const services = await this.reflectionClient.listServices();
		return services.map((s) => s.name);
	}

	/**
	 * Get methods for a specific service.
	 */
	async getServiceMethods(serviceName: string): Promise<MethodInfo[]> {
		const detail = await this.reflectionClient.getServiceDetail(serviceName);
		return detail.methods;
	}

	/**
	 * Get the input message template for a method.
	 */
	async getMethodInputTemplate(
		serviceName: string,
		methodName: string,
	): Promise<Record<string, unknown>> {
		const detail = await this.reflectionClient.getServiceDetail(serviceName);
		const method = detail.methods.find((m) => m.name === methodName);
		if (!method) {
			throw new Error(`Method "${methodName}" not found in service "${serviceName}"`);
		}
		return this.reflectionClient.generateMessageTemplate(method.inputType);
	}

	/**
	 * Invoke a gRPC method dynamically.
	 *
	 * Supports unary and server-streaming calls.
	 * For server-streaming, all messages are collected into an array.
	 */
	async invoke(
		serviceName: string,
		methodName: string,
		requestData: Record<string, unknown>,
		options?: GrpcCallOptions,
	): Promise<GrpcCallResult> {
		// Get service details to find the method
		const detail = await this.reflectionClient.getServiceDetail(serviceName);
		const method = detail.methods.find((m) => m.name === methodName);
		if (!method) {
			throw new Error(`Method "${methodName}" not found in service "${serviceName}"`);
		}

		// Ensure message types are loaded in the reflection client
		await this.reflectionClient.getMessageSchema(method.inputType);
		await this.reflectionClient.getMessageSchema(method.outputType);

		// Build the method definition
		const root = await this.getOrBuildRoot(serviceName);

		const requestType = root.lookupType(method.inputType);
		const responseType = root.lookupType(method.outputType);

		const path = `/${serviceName}/${methodName}`;

		const methodDefinition: grpc.MethodDefinition<
			Record<string, unknown>,
			Record<string, unknown>
		> = {
			path,
			requestStream: method.clientStreaming,
			responseStream: method.serverStreaming,
			requestSerialize: (value: Record<string, unknown>) => {
				const errMsg = requestType.verify(value);
				const msg = errMsg ? requestType.create(value) : requestType.fromObject(value);
				return Buffer.from(requestType.encode(msg).finish());
			},
			requestDeserialize: (buffer: Buffer) => {
				return requestType.decode(buffer).toJSON() as Record<string, unknown>;
			},
			responseSerialize: (value: Record<string, unknown>) => {
				const msg = responseType.create(value);
				return Buffer.from(responseType.encode(msg).finish());
			},
			responseDeserialize: (buffer: Buffer) => {
				return responseType.decode(buffer).toJSON() as Record<string, unknown>;
			},
		};

		const client = new grpc.Client(this.serverAddress, this.credentials, {});

		// Build metadata
		const metadata = new grpc.Metadata();
		if (options?.metadata) {
			for (const [key, value] of Object.entries(options.metadata)) {
				metadata.add(key, value);
			}
		}

		// Build call options
		const callOptions: grpc.CallOptions = {};
		if (options?.timeoutMs) {
			callOptions.deadline = new Date(Date.now() + options.timeoutMs);
		}

		if (method.serverStreaming && !method.clientStreaming) {
			// Server streaming call
			return this.invokeServerStreaming(
				client,
				methodDefinition,
				requestData,
				metadata,
				callOptions,
			);
		} else if (!method.serverStreaming && !method.clientStreaming) {
			// Unary call
			return this.invokeUnary(client, methodDefinition, requestData, metadata, callOptions);
		} else if (method.clientStreaming && !method.serverStreaming) {
			// Client streaming - send single message as a stream
			return this.invokeClientStreaming(
				client,
				methodDefinition,
				requestData,
				metadata,
				callOptions,
			);
		} else {
			// Bidirectional streaming - send single message, collect responses
			return this.invokeBidiStreaming(client, methodDefinition, requestData, metadata, callOptions);
		}
	}

	private invokeUnary(
		client: grpc.Client,
		methodDef: grpc.MethodDefinition<Record<string, unknown>, Record<string, unknown>>,
		requestData: Record<string, unknown>,
		metadata: grpc.Metadata,
		callOptions: grpc.CallOptions,
	): Promise<GrpcCallResult> {
		return new Promise((resolve, reject) => {
			client.makeUnaryRequest(
				methodDef.path,
				methodDef.requestSerialize,
				methodDef.responseDeserialize,
				requestData,
				metadata,
				callOptions,
				(error: grpc.ServiceError | null, response?: Record<string, unknown>) => {
					client.close();
					if (error) {
						reject(
							new Error(
								`gRPC call failed [${grpc.status[error.code]}]: ${error.details || error.message}`,
							),
						);
					} else {
						resolve({
							response: response || {},
						});
					}
				},
			);
		});
	}

	private invokeServerStreaming(
		client: grpc.Client,
		methodDef: grpc.MethodDefinition<Record<string, unknown>, Record<string, unknown>>,
		requestData: Record<string, unknown>,
		metadata: grpc.Metadata,
		callOptions: grpc.CallOptions,
	): Promise<GrpcCallResult> {
		return new Promise((resolve, reject) => {
			const responses: Record<string, unknown>[] = [];

			const call = client.makeServerStreamRequest(
				methodDef.path,
				methodDef.requestSerialize,
				methodDef.responseDeserialize,
				requestData,
				metadata,
				callOptions,
			);

			call.on('data', (response: Record<string, unknown>) => {
				responses.push(response);
			});

			call.on('error', (error: grpc.ServiceError) => {
				client.close();
				reject(
					new Error(
						`gRPC stream error [${grpc.status[error.code]}]: ${error.details || error.message}`,
					),
				);
			});

			call.on('end', () => {
				client.close();
				resolve({
					response: { items: responses, count: responses.length },
				});
			});
		});
	}

	private invokeClientStreaming(
		client: grpc.Client,
		methodDef: grpc.MethodDefinition<Record<string, unknown>, Record<string, unknown>>,
		requestData: Record<string, unknown>,
		metadata: grpc.Metadata,
		callOptions: grpc.CallOptions,
	): Promise<GrpcCallResult> {
		return new Promise((resolve, reject) => {
			const call = client.makeClientStreamRequest(
				methodDef.path,
				methodDef.requestSerialize,
				methodDef.responseDeserialize,
				metadata,
				callOptions,
				(error: grpc.ServiceError | null, response?: Record<string, unknown>) => {
					client.close();
					if (error) {
						reject(
							new Error(
								`gRPC call failed [${grpc.status[error.code]}]: ${error.details || error.message}`,
							),
						);
					} else {
						resolve({ response: response || {} });
					}
				},
			);

			// If requestData has an 'items' array, send each as a separate message
			const items = requestData.items;
			if (Array.isArray(items)) {
				for (const item of items) {
					call.write(item as Record<string, unknown>);
				}
			} else {
				call.write(requestData);
			}

			call.end();
		});
	}

	private invokeBidiStreaming(
		client: grpc.Client,
		methodDef: grpc.MethodDefinition<Record<string, unknown>, Record<string, unknown>>,
		requestData: Record<string, unknown>,
		metadata: grpc.Metadata,
		callOptions: grpc.CallOptions,
	): Promise<GrpcCallResult> {
		return new Promise((resolve, reject) => {
			const responses: Record<string, unknown>[] = [];

			const call = client.makeBidiStreamRequest(
				methodDef.path,
				methodDef.requestSerialize,
				methodDef.responseDeserialize,
				metadata,
				callOptions,
			);

			call.on('data', (response: Record<string, unknown>) => {
				responses.push(response);
			});

			call.on('error', (error: grpc.ServiceError) => {
				client.close();
				reject(
					new Error(
						`gRPC bidi stream error [${grpc.status[error.code]}]: ${error.details || error.message}`,
					),
				);
			});

			call.on('end', () => {
				client.close();
				resolve({
					response: { items: responses, count: responses.length },
				});
			});

			// Send request data
			const items = requestData.items;
			if (Array.isArray(items)) {
				for (const item of items) {
					call.write(item as Record<string, unknown>);
				}
			} else {
				call.write(requestData);
			}

			call.end();
		});
	}

	/**
	 * Get or build a protobuf Root with the service types loaded.
	 */
	private async getOrBuildRoot(serviceName: string): Promise<protobuf.Root> {
		if (this.root) {
			return this.root;
		}

		// This is populated as a side effect of getServiceDetail
		await this.reflectionClient.getServiceDetail(serviceName);

		// The reflection client caches the root; we need to re-fetch descriptors
		// and build our own root. For now, we'll rely on the reflection client's
		// internal state by calling getMessageSchema which populates the root.
		const detail = await this.reflectionClient.getServiceDetail(serviceName);
		for (const method of detail.methods) {
			await this.reflectionClient.getMessageSchema(method.inputType);
			await this.reflectionClient.getMessageSchema(method.outputType);
		}

		// We need access to the root - let's build it via getMessageSchema side effects
		// The reflection client builds a root internally. We'll use a workaround:
		// re-fetch the file descriptors and parse them ourselves.
		this.root = (this.reflectionClient as unknown as { root: protobuf.Root }).root;

		if (!this.root) {
			throw new Error('Failed to build protobuf root from reflection data');
		}

		return this.root;
	}

	/**
	 * Close all connections.
	 */
	close(): void {
		this.reflectionClient.close();
	}
}
