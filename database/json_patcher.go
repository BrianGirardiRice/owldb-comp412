package database

import "github.com/RICE-COMP318-FALL25/owldb-p1group34/jsondata"

type jsonPatchVisitor struct {
}

// Process JSON Map by iterating through map, calling Accept
func (v jsonPatchVisitor) Map(m map[string]jsondata.JSONValue) (bool, error) {
	// Iterate through all items in map
	for _, val := range m {
		res, err := jsondata.Accept(val, v)
		if err != nil {
			return false, err
		}

		// Idk
	}
	return true, nil
}

// Process JSON slice by iterating through slice, calling Accept
func (v jsonPatchVisitor) Slice(s []jsondata.JSONValue) (bool, error) {
	for _, val := range s {
		res, err := jsondata.Accept(val, v)
		if err != nil {
			return false, err
		}

		// Idk
	}
	return true, nil
}

func (v jsonPatchVisitor) Bool(b bool) (bool, error) {
	//TODO implement me
	panic("implement me")
}

func (v jsonPatchVisitor) Float64(f float64) (bool, error) {
	//TODO implement me
	panic("implement me")
}

func (v jsonPatchVisitor) String(s string) (bool, error) {
	//TODO implement me
	panic("implement me")
}

func (v jsonPatchVisitor) Null() (bool, error) {
	//TODO implement me
	panic("implement me")
}

func New() jsonPatchVisitor {
	return jsonPatchVisitor{}
}
