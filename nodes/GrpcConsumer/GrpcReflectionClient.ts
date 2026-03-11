import * as grpc from '@grpc/grpc-js';
import * as protobuf from 'protobufjs';

/**
 * gRPC Server Reflection client.
 *
 * Implements the client side of the gRPC Server Reflection protocol
 * (both v1 and v1alpha) to discover services, methods, and message
 * schemas from a running gRPC server without needing .proto files.
 *
 * @see https://github.com/grpc/grpc/blob/master/doc/server-reflection.md
 */

// ---------- Proto definitions for the reflection service ----------

const REFLECTION_PROTO = `
syntax = "proto3";

package grpc.reflection.v1alpha;

service ServerReflection {
	rpc ServerReflectionInfo(stream ServerReflectionRequest) returns (stream ServerReflectionResponse);
}

message ServerReflectionRequest {
	string host = 1;
	oneof message_request {
		string file_by_filename = 3;
		string file_containing_symbol = 4;
		ExtensionRequest file_containing_extension = 5;
		string all_extension_numbers_of_type = 6;
		string list_services = 7;
	}
}

message ExtensionRequest {
	string containing_type = 1;
	int32 extension_number = 2;
}

message ServerReflectionResponse {
	string valid_host = 1;
	ServerReflectionRequest original_request = 2;
	oneof message_response {
		FileDescriptorResponse file_descriptor_response = 4;
		ExtensionNumberResponse all_extension_numbers_response = 5;
		ListServiceResponse list_services_response = 6;
		ErrorResponse error_response = 7;
	}
}

message FileDescriptorResponse {
	repeated bytes file_descriptor_proto = 1;
}

message ExtensionNumberResponse {
	string base_type_name = 1;
	repeated int32 extension_number = 2;
}

message ListServiceResponse {
	repeated ServiceResponse service = 1;
}

message ServiceResponse {
	string name = 1;
}

message ErrorResponse {
	int32 error_code = 1;
	string error_message = 2;
}
`;

const REFLECTION_PROTO_V1 = `
syntax = "proto3";

package grpc.reflection.v1;

service ServerReflection {
	rpc ServerReflectionInfo(stream ServerReflectionRequest) returns (stream ServerReflectionResponse);
}

message ServerReflectionRequest {
	string host = 1;
	oneof message_request {
		string file_by_filename = 3;
		string file_containing_symbol = 4;
		ExtensionRequest file_containing_extension = 5;
		string all_extension_numbers_of_type = 6;
		string list_services = 7;
	}
}

message ExtensionRequest {
	string containing_type = 1;
	int32 extension_number = 2;
}

message ServerReflectionResponse {
	string valid_host = 1;
	ServerReflectionRequest original_request = 2;
	oneof message_response {
		FileDescriptorResponse file_descriptor_response = 4;
		ExtensionNumberResponse all_extension_numbers_response = 5;
		ListServiceResponse list_services_response = 6;
		ErrorResponse error_response = 7;
	}
}

message FileDescriptorResponse {
	repeated bytes file_descriptor_proto = 1;
}

message ExtensionNumberResponse {
	string base_type_name = 1;
	repeated int32 extension_number = 2;
}

message ListServiceResponse {
	repeated ServiceResponse service = 1;
}

message ServiceResponse {
	string name = 1;
}

message ErrorResponse {
	int32 error_code = 1;
	string error_message = 2;
}
`;

export interface ServiceInfo {
	name: string;
}

export interface MethodInfo {
	name: string;
	fullName: string;
	service: string;
	inputType: string;
	outputType: string;
	clientStreaming: boolean;
	serverStreaming: boolean;
}

export interface FieldInfo {
	name: string;
	type: string;
	label: string;
	number: number;
	oneofName?: string;
	defaultValue?: unknown;
	isMap: boolean;
	isRepeated: boolean;
	messageType?: string;
	enumValues?: string[];
}

export interface MessageSchema {
	name: string;
	fullName: string;
	fields: FieldInfo[];
	nestedMessages: MessageSchema[];
	nestedEnums: EnumInfo[];
}

export interface EnumInfo {
	name: string;
	fullName: string;
	values: { name: string; number: number }[];
}

export interface ServiceDetail {
	name: string;
	methods: MethodInfo[];
}

type ReflectionVersion = 'v1alpha' | 'v1';

/**
 * Creates a gRPC Reflection client that communicates with a remote server
 * to discover available services, methods, and their message schemas.
 */
export class GrpcReflectionClient {
	private channel: grpc.Channel;
	private credentials: grpc.ChannelCredentials;
	private serverAddress: string;
	private root: protobuf.Root | null = null;
	private reflectionVersion: ReflectionVersion | null = null;

	constructor(serverAddress: string, credentials?: grpc.ChannelCredentials) {
		this.serverAddress = serverAddress;
		this.credentials = credentials || grpc.credentials.createInsecure();
		this.channel = new grpc.Channel(this.serverAddress, this.credentials, {});
	}

	/**
	 * Detect which reflection version the server supports (v1 or v1alpha).
	 */
	private async detectReflectionVersion(): Promise<ReflectionVersion> {
		if (this.reflectionVersion) {
			return this.reflectionVersion;
		}

		// Try v1 first, fall back to v1alpha
		try {
			await this.listServicesWithVersion('v1');
			this.reflectionVersion = 'v1';
			return 'v1';
		} catch {
			try {
				await this.listServicesWithVersion('v1alpha');
				this.reflectionVersion = 'v1alpha';
				return 'v1alpha';
			} catch (e) {
				throw new Error(
					`Server at ${this.serverAddress} does not support gRPC Server Reflection (tried v1 and v1alpha). ` +
						`Make sure the server has reflection enabled. Error: ${(e as Error).message}`,
				);
			}
		}
	}

	/**
	 * Build the reflection service definition for a specific version.
	 */
	private buildReflectionServiceDef(version: ReflectionVersion): grpc.ServiceDefinition {
		const protoSource = version === 'v1' ? REFLECTION_PROTO_V1 : REFLECTION_PROTO;
		const pkg = version === 'v1' ? 'grpc.reflection.v1' : 'grpc.reflection.v1alpha';

		const root = protobuf.parse(protoSource).root;

		const requestType = root.lookupType(`${pkg}.ServerReflectionRequest`);
		const responseType = root.lookupType(`${pkg}.ServerReflectionResponse`);

		const methodDef: grpc.MethodDefinition<unknown, unknown> = {
			path: `/${pkg}.ServerReflection/ServerReflectionInfo`,
			requestStream: true,
			responseStream: true,
			requestSerialize: (value: unknown) => {
				const msg = requestType.create(value as Record<string, unknown>);
				return Buffer.from(requestType.encode(msg).finish());
			},
			requestDeserialize: (buffer: Buffer) => {
				return requestType.decode(buffer) as unknown;
			},
			responseSerialize: (value: unknown) => {
				const msg = responseType.create(value as Record<string, unknown>);
				return Buffer.from(responseType.encode(msg).finish());
			},
			responseDeserialize: (buffer: Buffer) => {
				return responseType.decode(buffer) as unknown;
			},
		};

		return {
			ServerReflectionInfo: methodDef,
		} as unknown as grpc.ServiceDefinition;
	}

	/**
	 * Make a single reflection request and get the response.
	 */
	private makeReflectionCall(
		request: Record<string, unknown>,
		version: ReflectionVersion,
	): Promise<Record<string, unknown>> {
		return new Promise((resolve, reject) => {
			const serviceDef = this.buildReflectionServiceDef(version);
			const client = new grpc.Client(this.serverAddress, this.credentials, {});

			const call = client.makeBidiStreamRequest(
				(serviceDef.ServerReflectionInfo as grpc.MethodDefinition<unknown, unknown>).path,
				(serviceDef.ServerReflectionInfo as grpc.MethodDefinition<unknown, unknown>)
					.requestSerialize,
				(serviceDef.ServerReflectionInfo as grpc.MethodDefinition<unknown, unknown>)
					.responseDeserialize,
				new grpc.Metadata(),
				{},
			);

			let resolved = false;

			call.on('data', (response: Record<string, unknown>) => {
				if (!resolved) {
					resolved = true;
					resolve(response);
					call.end();
				}
			});

			call.on('error', (error: grpc.ServiceError) => {
				if (!resolved) {
					resolved = true;
					reject(error);
				}
			});

			call.on('end', () => {
				if (!resolved) {
					resolved = true;
					reject(new Error('Reflection call ended without response'));
				}
			});

			call.write(request);
		});
	}

	/**
	 * List services using a specific reflection version.
	 */
	private async listServicesWithVersion(version: ReflectionVersion): Promise<ServiceInfo[]> {
		const response = await this.makeReflectionCall(
			{
				listServices: '*',
			},
			version,
		);

		const listResponse = response.listServicesResponse as
			| { service: Array<{ name: string }> }
			| undefined;
		if (!listResponse) {
			const errorResponse = response.errorResponse as
				| { errorMessage: string; errorCode: number }
				| undefined;
			throw new Error(`Reflection error: ${errorResponse?.errorMessage || 'Unknown error'}`);
		}

		return (listResponse.service || []).map((s) => ({ name: s.name }));
	}

	/**
	 * List all services available on the gRPC server.
	 * Filters out the reflection service itself.
	 */
	async listServices(): Promise<ServiceInfo[]> {
		const version = await this.detectReflectionVersion();
		const services = await this.listServicesWithVersion(version);

		// Filter out the reflection service itself
		return services.filter(
			(s) => !s.name.startsWith('grpc.reflection.') && !s.name.startsWith('grpc.health.'),
		);
	}

	/**
	 * Get file descriptor proto for a symbol (service or message).
	 */
	private async getFileDescriptorForSymbol(symbol: string): Promise<Buffer[]> {
		const version = await this.detectReflectionVersion();
		const response = await this.makeReflectionCall(
			{
				fileContainingSymbol: symbol,
			},
			version,
		);

		const fdResponse = response.fileDescriptorResponse as
			| { fileDescriptorProto: (Buffer | Uint8Array)[] }
			| undefined;
		if (!fdResponse) {
			const errorResponse = response.errorResponse as
				| { errorMessage: string; errorCode: number }
				| undefined;
			throw new Error(
				`Failed to get file descriptor for symbol "${symbol}": ${errorResponse?.errorMessage || 'Unknown error'}`,
			);
		}

		return (fdResponse.fileDescriptorProto || []).map((fd) => Buffer.from(fd));
	}

	/**
	 * Parse file descriptor proto buffers into a protobuf Root for inspection.
	 */
	private parseFileDescriptors(descriptorBuffers: Buffer[]): protobuf.Root {
		const root = new protobuf.Root();

		// Use the google.protobuf.FileDescriptorProto to decode each buffer
		const FileDescriptorProto =
			protobuf.roots['decorated']?.lookupType('google.protobuf.FileDescriptorProto') ??
			this.getFileDescriptorProtoType();

		for (const buf of descriptorBuffers) {
			const fd = FileDescriptorProto.decode(buf) as protobuf.Message & {
				name: string;
				package: string;
				dependency: string[];
				messageType: Array<Record<string, unknown>>;
				enumType: Array<Record<string, unknown>>;
				service: Array<Record<string, unknown>>;
			};

			this.addFileDescriptorToRoot(root, fd as unknown as Record<string, unknown>);
		}

		root.resolveAll();
		return root;
	}

	/**
	 * Get or build the FileDescriptorProto type for decoding raw descriptors.
	 */
	private getFileDescriptorProtoType(): protobuf.Type {
		const descriptorProto = `
syntax = "proto2";
package google.protobuf;

message FileDescriptorProto {
	optional string name = 1;
	optional string package = 2;
	repeated string dependency = 3;
	repeated int32 public_dependency = 10;
	repeated int32 weak_dependency = 11;
	repeated DescriptorProto message_type = 4;
	repeated EnumDescriptorProto enum_type = 5;
	repeated ServiceDescriptorProto service = 6;
	repeated FieldDescriptorProto extension = 7;
	optional FileOptions options = 8;
	optional SourceCodeInfo source_code_info = 9;
	optional string syntax = 12;
}

message DescriptorProto {
	optional string name = 1;
	repeated FieldDescriptorProto field = 2;
	repeated FieldDescriptorProto extension = 6;
	repeated DescriptorProto nested_type = 3;
	repeated EnumDescriptorProto enum_type = 4;
	repeated ExtensionRange extension_range = 5;
	repeated OneofDescriptorProto oneof_decl = 8;
	optional MessageOptions options = 7;
	repeated ReservedRange reserved_range = 9;
	repeated string reserved_name = 10;

	message ExtensionRange {
		optional int32 start = 1;
		optional int32 end = 2;
	}

	message ReservedRange {
		optional int32 start = 1;
		optional int32 end = 2;
	}
}

message FieldDescriptorProto {
	optional string name = 1;
	optional int32 number = 3;
	optional FieldDescriptorProto.Label label = 4;
	optional FieldDescriptorProto.Type type = 5;
	optional string type_name = 6;
	optional string default_value = 7;
	optional int32 oneof_index = 9;
	optional string json_name = 10;
	optional FieldOptions options = 8;

	enum Type {
		TYPE_DOUBLE = 1;
		TYPE_FLOAT = 2;
		TYPE_INT64 = 3;
		TYPE_UINT64 = 4;
		TYPE_INT32 = 5;
		TYPE_FIXED64 = 6;
		TYPE_FIXED32 = 7;
		TYPE_BOOL = 8;
		TYPE_STRING = 9;
		TYPE_GROUP = 10;
		TYPE_MESSAGE = 11;
		TYPE_BYTES = 12;
		TYPE_UINT32 = 13;
		TYPE_ENUM = 14;
		TYPE_SFIXED32 = 15;
		TYPE_SFIXED64 = 16;
		TYPE_SINT32 = 17;
		TYPE_SINT64 = 18;
	}

	enum Label {
		LABEL_OPTIONAL = 1;
		LABEL_REQUIRED = 2;
		LABEL_REPEATED = 3;
	}
}

message OneofDescriptorProto {
	optional string name = 1;
	optional OneofOptions options = 2;
}

message EnumDescriptorProto {
	optional string name = 1;
	repeated EnumValueDescriptorProto value = 2;
	optional EnumOptions options = 3;
}

message EnumValueDescriptorProto {
	optional string name = 1;
	optional int32 number = 2;
	optional EnumValueOptions options = 3;
}

message ServiceDescriptorProto {
	optional string name = 1;
	repeated MethodDescriptorProto method = 2;
	optional ServiceOptions options = 3;
}

message MethodDescriptorProto {
	optional string name = 1;
	optional string input_type = 2;
	optional string output_type = 3;
	optional MethodOptions options = 4;
	optional bool client_streaming = 5;
	optional bool server_streaming = 6;
}

message FileOptions {
	optional string java_package = 1;
	optional string java_outer_classname = 8;
	optional bool java_multiple_files = 10;
	optional string go_package = 11;
	optional bool cc_generic_services = 16;
	optional bool java_generic_services = 17;
	optional bool py_generic_services = 18;
	optional bool deprecated = 23;
	optional bool cc_enable_arenas = 31;
	optional string objc_class_prefix = 36;
	optional string csharp_namespace = 37;
}

message MessageOptions {
	optional bool message_set_wire_format = 1;
	optional bool no_standard_descriptor_accessor = 2;
	optional bool deprecated = 3;
	optional bool map_entry = 7;
}

message FieldOptions {
	optional bool packed = 2;
	optional bool lazy = 5;
	optional bool deprecated = 3;
}

message OneofOptions {}
message EnumOptions { optional bool deprecated = 3; }
message EnumValueOptions { optional bool deprecated = 1; }
message ServiceOptions { optional bool deprecated = 33; }
message MethodOptions { optional bool deprecated = 33; }
message SourceCodeInfo { repeated Location location = 1; message Location { repeated int32 path = 1; repeated int32 span = 2; optional string leading_comments = 3; optional string trailing_comments = 4; repeated string leading_detached_comments = 6; } }
`;

		const root = protobuf.parse(descriptorProto).root;
		return root.lookupType('google.protobuf.FileDescriptorProto');
	}

	/**
	 * Add a decoded file descriptor into a protobuf Root.
	 */
	private addFileDescriptorToRoot(root: protobuf.Root, fd: Record<string, unknown>): void {
		const pkg = (fd.package as string) || '';
		const ns = pkg ? root.define(pkg) : root;

		// Add messages
		const messageTypes = (fd.messageType as Array<Record<string, unknown>>) || [];
		for (const msgDesc of messageTypes) {
			this.addMessageType(ns, msgDesc);
		}

		// Add enums
		const enumTypes = (fd.enumType as Array<Record<string, unknown>>) || [];
		for (const enumDesc of enumTypes) {
			this.addEnumType(ns, enumDesc);
		}

		// Add services
		const services = (fd.service as Array<Record<string, unknown>>) || [];
		for (const svcDesc of services) {
			this.addServiceType(ns, svcDesc);
		}
	}

	private addMessageType(ns: protobuf.NamespaceBase, msgDesc: Record<string, unknown>): void {
		const name = msgDesc.name as string;
		const type = new protobuf.Type(name);

		// Check if this is a map entry
		const options = msgDesc.options as Record<string, unknown> | undefined;
		if (options?.mapEntry) {
			type.setOption('map_entry', true);
		}

		// Add fields
		const fields = (msgDesc.field as Array<Record<string, unknown>>) || [];
		const oneofDecls = (msgDesc.oneofDecl as Array<Record<string, unknown>>) || [];

		// Add oneofs first
		for (const oneofDesc of oneofDecls) {
			const oneofName = oneofDesc.name as string;
			type.add(new protobuf.OneOf(oneofName));
		}

		for (const fieldDesc of fields) {
			const fieldName = fieldDesc.name as string;
			const fieldNumber = fieldDesc.number as number;
			const fieldType = this.resolveFieldType(fieldDesc);
			const fieldRule = this.resolveFieldLabel(fieldDesc);

			const field = new protobuf.Field(fieldName, fieldNumber, fieldType, fieldRule);

			// Handle oneof
			if (fieldDesc.oneofIndex !== undefined && fieldDesc.oneofIndex !== null) {
				const oneofIndex = fieldDesc.oneofIndex as number;
				if (oneofIndex < oneofDecls.length) {
					const oneofName = oneofDecls[oneofIndex].name as string;
					const oneof = type.oneofs[oneofName];
					if (oneof) {
						type.add(field);
						oneof.add(field);
						continue;
					}
				}
			}

			type.add(field);
		}

		// Add nested messages
		const nestedTypes = (msgDesc.nestedType as Array<Record<string, unknown>>) || [];
		for (const nestedDesc of nestedTypes) {
			this.addMessageType(type, nestedDesc);
		}

		// Add nested enums
		const enumTypes = (msgDesc.enumType as Array<Record<string, unknown>>) || [];
		for (const enumDesc of enumTypes) {
			this.addEnumType(type, enumDesc);
		}

		try {
			ns.add(type);
		} catch {
			// Type might already exist, ignore
		}
	}

	private addEnumType(ns: protobuf.NamespaceBase, enumDesc: Record<string, unknown>): void {
		const name = enumDesc.name as string;
		const values: Record<string, number> = {};

		const enumValues = (enumDesc.value as Array<Record<string, unknown>>) || [];
		for (const v of enumValues) {
			values[v.name as string] = v.number as number;
		}

		try {
			ns.add(new protobuf.Enum(name, values));
		} catch {
			// Enum might already exist, ignore
		}
	}

	private addServiceType(ns: protobuf.NamespaceBase, svcDesc: Record<string, unknown>): void {
		const name = svcDesc.name as string;
		const service = new protobuf.Service(name);

		const methods = (svcDesc.method as Array<Record<string, unknown>>) || [];
		for (const methodDesc of methods) {
			const methodName = methodDesc.name as string;
			const inputType = (methodDesc.inputType as string).replace(/^\./, '');
			const outputType = (methodDesc.outputType as string).replace(/^\./, '');
			const clientStreaming = (methodDesc.clientStreaming as boolean) || false;
			const serverStreaming = (methodDesc.serverStreaming as boolean) || false;

			service.add(
				new protobuf.Method(
					methodName,
					'rpc',
					inputType,
					outputType,
					clientStreaming,
					serverStreaming,
				),
			);
		}

		try {
			ns.add(service);
		} catch {
			// Service might already exist, ignore
		}
	}

	private resolveFieldType(fieldDesc: Record<string, unknown>): string {
		const typeMap: Record<number, string> = {
			1: 'double',
			2: 'float',
			3: 'int64',
			4: 'uint64',
			5: 'int32',
			6: 'fixed64',
			7: 'fixed32',
			8: 'bool',
			9: 'string',
			10: 'group',
			11: 'message', // TYPE_MESSAGE - resolved by type_name
			12: 'bytes',
			13: 'uint32',
			14: 'enum', // TYPE_ENUM - resolved by type_name
			15: 'sfixed32',
			16: 'sfixed64',
			17: 'sint32',
			18: 'sint64',
		};

		const typeNum = fieldDesc.type as number;

		// For message and enum types, use the type_name
		if ((typeNum === 11 || typeNum === 14) && fieldDesc.typeName) {
			return (fieldDesc.typeName as string).replace(/^\./, '');
		}

		return typeMap[typeNum] || 'string';
	}

	private resolveFieldLabel(fieldDesc: Record<string, unknown>): string | undefined {
		const label = fieldDesc.label as number;
		if (label === 3) return 'repeated';
		if (label === 2) return 'required';
		return undefined; // optional
	}

	/**
	 * Get detailed information about a specific service, including all its methods.
	 */
	async getServiceDetail(serviceName: string): Promise<ServiceDetail> {
		const descriptors = await this.getFileDescriptorForSymbol(serviceName);

		// We need to load all dependencies too - collect all descriptors
		const allDescriptors = [...descriptors];

		const root = this.parseFileDescriptors(allDescriptors);

		// Store root for later use
		this.root = root;

		const service = root.lookupService(serviceName);
		const methods: MethodInfo[] = [];

		for (const method of Object.values(service.methods)) {
			const resolvedMethod = method.resolve() as protobuf.Method & {
				resolvedRequestType?: protobuf.Type;
				resolvedResponseType?: protobuf.Type;
			};
			methods.push({
				name: method.name,
				fullName: `${serviceName}.${method.name}`,
				service: serviceName,
				inputType:
					resolvedMethod.resolvedRequestType?.fullName.replace(/^\./, '') || method.requestType,
				outputType:
					resolvedMethod.resolvedResponseType?.fullName.replace(/^\./, '') || method.responseType,
				clientStreaming: method.requestStream || false,
				serverStreaming: method.responseStream || false,
			});
		}

		return { name: serviceName, methods };
	}

	/**
	 * Get the message schema for a specific type.
	 */
	async getMessageSchema(typeName: string): Promise<MessageSchema> {
		let root = this.root;

		if (!root) {
			const descriptors = await this.getFileDescriptorForSymbol(typeName);
			root = this.parseFileDescriptors(descriptors);
			this.root = root;
		}

		try {
			const type = root.lookupType(typeName);
			return this.extractMessageSchema(type);
		} catch {
			// If type not found in cached root, try fetching descriptors for it
			const descriptors = await this.getFileDescriptorForSymbol(typeName);
			const newRoot = this.parseFileDescriptors(descriptors);

			// Merge into existing root
			for (const nested of newRoot.nestedArray) {
				try {
					root.add(nested);
				} catch {
					// Already exists, skip
				}
			}
			root.resolveAll();

			const type = root.lookupType(typeName);
			return this.extractMessageSchema(type);
		}
	}

	private extractMessageSchema(type: protobuf.Type): MessageSchema {
		const fields: FieldInfo[] = [];
		const nestedMessages: MessageSchema[] = [];
		const nestedEnums: EnumInfo[] = [];

		for (const field of type.fieldsArray) {
			const info: FieldInfo = {
				name: field.name,
				type: field.type,
				label: field.repeated ? 'repeated' : field.required ? 'required' : 'optional',
				number: field.id,
				isMap: field.map || false,
				isRepeated: field.repeated || false,
			};

			if (field.partOf) {
				info.oneofName = field.partOf.name;
			}

			if (field.resolvedType) {
				if (field.resolvedType instanceof protobuf.Type) {
					info.messageType = field.resolvedType.fullName.replace(/^\./, '');
				} else if (field.resolvedType instanceof protobuf.Enum) {
					info.enumValues = Object.keys(field.resolvedType.values);
				}
			}

			fields.push(info);
		}

		// Nested types
		for (const nested of type.nestedArray) {
			if (nested instanceof protobuf.Type) {
				nestedMessages.push(this.extractMessageSchema(nested));
			} else if (nested instanceof protobuf.Enum) {
				nestedEnums.push({
					name: nested.name,
					fullName: nested.fullName.replace(/^\./, ''),
					values: Object.entries(nested.values).map(([name, number]) => ({
						name,
						number: number as number,
					})),
				});
			}
		}

		return {
			name: type.name,
			fullName: type.fullName.replace(/^\./, ''),
			fields,
			nestedMessages,
			nestedEnums,
		};
	}

	/**
	 * Generate a JSON template for a message type (for the user to fill in).
	 */
	async generateMessageTemplate(typeName: string): Promise<Record<string, unknown>> {
		const schema = await this.getMessageSchema(typeName);
		return this.schemaToTemplate(schema);
	}

	private schemaToTemplate(schema: MessageSchema): Record<string, unknown> {
		const template: Record<string, unknown> = {};

		for (const field of schema.fields) {
			let value: unknown;

			if (field.enumValues && field.enumValues.length > 0) {
				value = field.enumValues[0];
			} else if (field.messageType) {
				// Find the nested message schema or use empty object
				const nested = schema.nestedMessages.find((m) => m.fullName === field.messageType);
				value = nested ? this.schemaToTemplate(nested) : {};
			} else {
				value = this.getDefaultForType(field.type);
			}

			if (field.isRepeated && !field.isMap) {
				value = [value];
			}

			template[field.name] = value;
		}

		return template;
	}

	private getDefaultForType(type: string): unknown {
		switch (type) {
			case 'string':
				return '';
			case 'bool':
				return false;
			case 'int32':
			case 'int64':
			case 'uint32':
			case 'uint64':
			case 'sint32':
			case 'sint64':
			case 'fixed32':
			case 'fixed64':
			case 'sfixed32':
			case 'sfixed64':
				return 0;
			case 'float':
			case 'double':
				return 0.0;
			case 'bytes':
				return '';
			default:
				return null;
		}
	}

	/**
	 * Close the channel.
	 */
	close(): void {
		this.channel.close();
	}
}
