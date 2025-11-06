import pytest
from tests.fakedata.id import generate_uuid

from botcall.streaming.action.record_email import (
    RecordEmail,
    RecordEmailParameters,
    RecordEmailbotcallActionConfig,
)
from botcall.streaming.models.actions import (
    TwilioPhoneConversationActionInput,
    VonagePhoneConversationActionInput,
)
from botcall.streaming.utils import create_conversation_id

# id is just a description of the parameterized test case's input
EMAIL_TEST_CASES = [
    pytest.param("kian@botcall.dev", True, id="valid_email_with_dev"),
    pytest.param("kian+tester@botcall.net", True, id="valid_email_with_plus_in_local_part"),
    pytest.param("kian-tester@botcall.org", True, id="valid_email_with_dash_in_local_part"),
    pytest.param("kian.botcall@dev.com", True, id="valid_email_with_dot_in_local_part"),
    pytest.param("kian@botcall", False, id="missing_tld"),
    pytest.param("kian", False, id="missing_at_and_tld"),
    pytest.param("kian@", False, id="missing_domain"),
    pytest.param("@botcall.dev", False, id="missing_local_part"),
    pytest.param(".kian@botcall.dev", False, id="leading_dot_in_local_part"),
    pytest.param("kian.@botcall.dev", False, id="trailing_dot_in_local_part"),
    pytest.param("kian..tester@botcall.com", False, id="consecutive_dots_in_local_part"),
    pytest.param("kian@vo..code.com", False, id="consecutive_dots_in_domain"),
    pytest.param("kian@botcall.com.", False, id="trailing_dot_in_domain"),
    pytest.param("ki'an@botcall.net", False, id="apostrophe_in_local_part"),
    pytest.param("kian@botcall..org", False, id="consecutive_dots_in_tld"),
    pytest.param("kian@.botcall.net", False, id="leading_dot_in_domain"),
]


@pytest.fixture
def record_email_action() -> RecordEmail:
    return RecordEmail(action_config=RecordEmailbotcallActionConfig())


@pytest.mark.asyncio
@pytest.mark.parametrize("email_input,expected_success", EMAIL_TEST_CASES)
async def test_vonage_email_validation(
    record_email_action: RecordEmail, email_input: str, expected_success: bool
):
    vonage_uuid = generate_uuid()
    res = await record_email_action.run(
        action_input=VonagePhoneConversationActionInput(
            action_config=RecordEmailbotcallActionConfig(),
            conversation_id=create_conversation_id(),
            params=RecordEmailParameters(
                raw_value="",
                formatted_value=email_input,
            ),
            vonage_uuid=str(vonage_uuid),
        ),
    )
    assert res.response.success == expected_success


@pytest.mark.asyncio
@pytest.mark.parametrize("email_input,expected_success", EMAIL_TEST_CASES)
async def test_twilio_email_validation(
    record_email_action: RecordEmail, email_input: str, expected_success: bool
):
    res = await record_email_action.run(
        action_input=TwilioPhoneConversationActionInput(
            action_config=RecordEmailbotcallActionConfig(),
            conversation_id=create_conversation_id(),
            params=RecordEmailParameters(
                raw_value="",
                formatted_value=email_input,
            ),
            twilio_sid="twilio_sid",
        ),
    )
    assert res.response.success == expected_success

