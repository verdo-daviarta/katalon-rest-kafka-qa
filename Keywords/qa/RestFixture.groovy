package qa

import com.kms.katalon.core.testobject.RequestObject
import com.kms.katalon.core.testobject.ResponseObject
import com.kms.katalon.core.testobject.TestObjectProperty
import com.kms.katalon.core.testobject.ConditionType
import com.kms.katalon.core.testobject.impl.HttpTextBodyContent
import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS
import groovy.json.JsonOutput
import groovy.json.JsonSlurper

class RestFixture {
    static ResponseObject send(String baseUrl, String method, String path, Map body = null) {
        RequestObject request = new RequestObject("${method} ${path}")
        request.setRestUrl(baseUrl + path)
        request.setRestRequestMethod(method)
        request.setConnectionTimeout(5000)
        request.setSocketTimeout(20000)
        request.setHttpHeaderProperties([
            new TestObjectProperty('Accept', ConditionType.EQUALS, 'application/json'),
            new TestObjectProperty('Content-Type', ConditionType.EQUALS, 'application/json')
        ])
        if (body != null) {
            request.setBodyContent(new HttpTextBodyContent(JsonOutput.toJson(body), 'UTF-8', 'application/json'))
        }
        WS.sendRequest(request)
    }

    static Map json(ResponseObject response) {
        new JsonSlurper().parseText(response.getResponseBodyContent()) as Map
    }
}
