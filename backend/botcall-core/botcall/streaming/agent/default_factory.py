from botcall.streaming.agent.abstract_factory import AbstractAgentFactory
from botcall.streaming.agent.anthropic_agent import AnthropicAgent
from botcall.streaming.agent.base_agent import BaseAgent
from botcall.streaming.agent.chat_gpt_agent import ChatGPTAgent
from botcall.streaming.agent.echo_agent import EchoAgent
from botcall.streaming.agent.restful_user_implemented_agent import RESTfulUserImplementedAgent
from botcall.streaming.models.agent import (
    AgentConfig,
    AnthropicAgentConfig,
    ChatGPTAgentConfig,
    EchoAgentConfig,
    RESTfulUserImplementedAgentConfig,
)


class DefaultAgentFactory(AbstractAgentFactory):
    def create_agent(self, agent_config: AgentConfig) -> BaseAgent:
        if isinstance(agent_config, ChatGPTAgentConfig):
            return ChatGPTAgent(agent_config=agent_config)
        elif isinstance(agent_config, EchoAgentConfig):
            return EchoAgent(agent_config=agent_config)
        elif isinstance(agent_config, RESTfulUserImplementedAgentConfig):
            return RESTfulUserImplementedAgent(agent_config=agent_config)
        elif isinstance(agent_config, AnthropicAgentConfig):
            return AnthropicAgent(agent_config=agent_config)
        raise Exception("Invalid agent config", agent_config.type)

