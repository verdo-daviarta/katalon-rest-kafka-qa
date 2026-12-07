import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS
import internal.GlobalVariable
import qa.RestFixture

String baseUrl = GlobalVariable.apiBaseUrl
String eventId = UUID.randomUUID().toString()
Map event = [eventId: eventId, eventType: 'ORDER_CREATED', orderId: 'ORD-1001', amount: 125000, currency: 'IDR']
String eventPath = "/events/${eventId}"

// Katalon produces an event through the REST API.
def published = RestFixture.send(baseUrl, 'POST', '/events', event)
WS.verifyResponseStatusCode(published, 201)
try {
    assert RestFixture.json(published) == event

    // Katalon consumes the same event through a separate HTTP request.
    def consumed = RestFixture.send(baseUrl, 'GET', eventPath)
    WS.verifyResponseStatusCode(consumed, 200)
    assert RestFixture.json(consumed) == event

    def duplicate = RestFixture.send(baseUrl, 'POST', '/events', event)
    WS.verifyResponseStatusCode(duplicate, 409)
    assert RestFixture.json(duplicate).error == 'EVENT_ALREADY_EXISTS'

    def missing = RestFixture.send(baseUrl, 'GET', "/events/${UUID.randomUUID()}")
    WS.verifyResponseStatusCode(missing, 404)
    assert RestFixture.json(missing).error == 'EVENT_NOT_FOUND'
} finally {
    def deleted = RestFixture.send(baseUrl, 'DELETE', eventPath)
    WS.verifyResponseStatusCode(deleted, 204)
}
