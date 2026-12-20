package mlnodeapi

import "context"

const (
	gpuDevicesPath = "/api/v1/gpu/devices"
	gpuDriverPath  = "/api/v1/gpu/driver"
)

// GetGPUDevices lists the CUDA devices of the ML node; the list is empty without GPUs or NVML.
// An ML node without the endpoint yields [ErrNotImplemented].
func (c *Client) GetGPUDevices(ctx context.Context) (*GPUDevicesResponse, error) {
	var devices GPUDevicesResponse
	r := c.probe("gpu_devices", c.endpoint.ControlURL, gpuDevicesPath)
	r.result = &devices
	return &devices, c.do(ctx, r)
}

// GetGPUDriver reads the CUDA driver version information from NVML.
func (c *Client) GetGPUDriver(ctx context.Context) (*DriverInfo, error) {
	var driver DriverInfo
	r := c.probe("gpu_driver", c.endpoint.ControlURL, gpuDriverPath)
	r.result = &driver
	return &driver, c.do(ctx, r)
}
