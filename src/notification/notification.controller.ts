import { Controller, MessageEvent, Param, Sse } from '@nestjs/common'
import { NotificationService } from './notification.service'
import { Observable } from 'rxjs'

@Controller('notification')
export class NotificationController {
	constructor(private readonly notificationService: NotificationService) {}

	// @Get('sse')
	// index(@Res() response: Response) {
	//   response
	//     .type('text/html')
	//     .send(readFileSync(join(__dirname,'assets', 'html', 'index.html')).toString());
	// }

	@Sse(':userId')
	subscribeToNotification(@Param('userId') userId: string): Observable<MessageEvent> {
		return this.notificationService.subscribeToNotification(Number(userId))
	}
}
