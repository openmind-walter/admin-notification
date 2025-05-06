import { IsNotEmpty, IsString } from 'class-validator'

export default class SSEOnConnectionDto {
	@IsString()
	@IsNotEmpty()
	userId: string
}
