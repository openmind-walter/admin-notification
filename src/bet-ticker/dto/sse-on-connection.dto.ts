import { IsNotEmpty, IsString } from 'class-validator'

export default class SSEOnConnectionDto {
	@IsString()
	@IsNotEmpty()
	userId: string

	@IsString()
	@IsNotEmpty()
	uniqueId: string // Added uniqueId field
}
