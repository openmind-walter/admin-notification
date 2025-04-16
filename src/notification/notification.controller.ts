import { Controller, MessageEvent, Param, Sse } from '@nestjs/common'
import { Observable } from 'rxjs'

import { NotificationService } from './notification.service'

@Controller('notification')
export class NotificationController {
	constructor(private readonly notificationService: NotificationService) {}

	@Sse(':userId')
	subscribeToNotification(@Param('userId') userId: string): Observable<MessageEvent> {
		return this.notificationService.subscribeToNotification(Number(userId))
	}
}
