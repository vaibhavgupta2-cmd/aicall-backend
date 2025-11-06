from typing import Type

from pydantic.v1 import BaseModel

from botcall.streaming.action.base_action import BaseAction
from botcall.streaming.models.actions import ActionConfig as botcallActionConfig
from botcall.streaming.models.actions import ActionInput, ActionOutput


class WaitbotcallActionConfig(botcallActionConfig, type="action_wait"):  # type: ignore
    pass


class WaitParameters(BaseModel):
    pass


class WaitResponse(BaseModel):
    success: bool


class Wait(
    BaseAction[
        WaitbotcallActionConfig,
        WaitParameters,
        WaitResponse,
    ]
):
    description: str = (
        "Use this action to wait for the IVR to finish talking or to continue waiting on hold."
    )
    parameters_type: Type[WaitParameters] = WaitParameters
    response_type: Type[WaitResponse] = WaitResponse

    def __init__(
        self,
        action_config: WaitbotcallActionConfig,
    ):
        super().__init__(
            action_config,
            quiet=True,
            should_respond="never",
        )

    async def run(self, action_input: ActionInput[WaitParameters]) -> ActionOutput[WaitResponse]:
        if action_input.user_message_tracker is not None:
            await action_input.user_message_tracker.wait()

        return ActionOutput(
            action_type=action_input.action_config.type,
            response=WaitResponse(success=True),
        )

